// e2e-test：在 K8s 集群内运行的通吃测试程序。
//
// 目标：用一个进程完成「造数(播种) → 确定性下单/撤单 → 批量随机下单/撤单 → 等待收敛 → 校验」，
// 以退出码 0 表示 PASS，非零表示 FAIL。
//
// 设计要点（与测试方案.md 对应）：
//   - 写操作（下单/撤单）走网关 HTTP，覆盖「限流/幂等 → 订单服务锁资金/落库/Outbox → Kafka → 撮合 → 结算」全链路。
//   - 读校验直连 MySQL（balance/locked/订单 status 是权威数据），小数用 shopspring/decimal 精确比对。
//   - 确定性场景使用 BTC-USD（U1/U2），批量场景使用 ETH-USD（另一批用户），
//     二者走不同交易对/不同 Kafka partition，互不干扰，避免批量热路径乱序影响确定性断言。
package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"os"
	"strings"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/shopspring/decimal"
)

const (
	symbolBTCUSD = "BTC-USD"
	symbolETHUSD = "ETH-USD"

	// 订单状态（与 internal/domain/model.go 一致）
	statusFilled   = 3
	statusCanceled = 4

	httpRetryCount = 6
)

// 测试用户（UUID 写死，便于清理与断言；与真实 UUIDv7 明显区分，不会冲突）
var (
	u1 = uuid.MustParse("00000000-0000-0000-0000-000000000001")
	u2 = uuid.MustParse("00000000-0000-0000-0000-000000000002")

	batchUsers = func() []uuid.UUID {
		us := make([]uuid.UUID, 0, 10)
		for i := 10; i < 20; i++ {
			us = append(us, uuid.MustParse(fmt.Sprintf("00000000-0000-0000-0000-%012d", i)))
		}
		return us
	}()

	allUsers = append(append([]uuid.UUID{}, u1, u2), batchUsers...)
)

var httpClient = &http.Client{Timeout: 15 * time.Second}

var failures []string

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	os.Exit(run())
}

func run() int {
	dsn := getenv("DATABASE_URL", "root:atlas@tcp(localhost:3306)/atlas?parseTime=true")
	gw := strings.TrimRight(getenv("GATEWAY_URL", "http://localhost:8100"), "/")
	redisAddr := getenv("REDIS_URL", "localhost:6379")

	db, err := openDB(dsn)
	if err != nil {
		log.Fatalf("FAIL: 连接数据库失败: %v", err)
	}
	defer db.Close()
	log.Printf("已连接 MySQL")

	// 0) 重置 Redis（清空限流 / 幂等 / 订单簿快照，避免上次运行残留影响本次）。
	//    Redis 在本项目里只是缓存与限流，失败不致命，仅告警。
	if err := resetRedis(redisAddr); err != nil {
		log.Printf("WARN: 重置 Redis 失败: %v", err)
	}

	// 1) 清理 + 播种
	if err := cleanup(db, allUsers); err != nil {
		log.Fatalf("FAIL: 清理历史测试数据失败: %v", err)
	}
	totals, err := seed(db)
	if err != nil {
		log.Fatalf("FAIL: 播种测试数据失败: %v", err)
	}
	log.Printf("播种完成，各币种总供给: %v", totals)

	// 2) 确定性场景（BTC-USD，U1/U2）
	log.Printf("=== 确定性场景 (BTC-USD) ===")
	orderA := mustPlaceOrder(gw, u1, symbolBTCUSD, "SELL", "50000", "2") // 无对手盘，挂单
	time.Sleep(150 * time.Millisecond)
	orderB := mustPlaceOrder(gw, u2, symbolBTCUSD, "BUY", "50000", "1") // 与 A 成交 1 BTC @50000
	time.Sleep(150 * time.Millisecond)
	orderC := mustPlaceOrder(gw, u2, symbolBTCUSD, "BUY", "52000", "1") // 与 A 剩余 1 BTC 成交 @50000，退 2000
	time.Sleep(150 * time.Millisecond)
	orderD := mustPlaceOrder(gw, u1, symbolBTCUSD, "SELL", "49000", "1") // 无对手盘，挂单
	time.Sleep(150 * time.Millisecond)
	if _, err := cancelOrder(gw, orderD, u1); err != nil { // 撤单 D，解锁 1 BTC
		log.Printf("WARN: 撤单 D 失败: %v", err)
	}

	// 3) 批量场景（ETH-USD，批量用户）
	log.Printf("=== 批量场景 (ETH-USD) ===")
	if err := placeBatchScenario(gw); err != nil {
		log.Fatalf("FAIL: 批量下单失败: %v", err)
	}

	// 4) 等待批量撮合收敛后，撤掉所有未成交单
	if !waitBatchSettled(db, batchUsers, 90*time.Second) {
		log.Fatalf("FAIL: 批量撮合收敛超时")
	}
	if err := cancelAllUnfilled(db, gw, batchUsers); err != nil {
		log.Fatalf("FAIL: 批量撤单失败: %v", err)
	}

	// 5) 最终收敛：outbox 清空 / 所有订单终态 / locked 全部归零
	if !waitFinalConverged(db, allUsers, 90*time.Second) {
		log.Fatalf("FAIL: 最终收敛超时")
	}

	// 6) 校验
	verify(db, totals, orderA, orderB, orderC, orderD)

	if len(failures) > 0 {
		log.Printf("FAIL: 共 %d 项校验失败", len(failures))
		for _, f := range failures {
			log.Printf("  - %s", f)
		}
		return 1
	}

	// 7) 测试通过后清理本次数据，保持环境干净；失败时保留现场便于排查。
	//    （下一次运行的开头仍会再清理一遍，双重保险。）
	if err := cleanup(db, allUsers); err != nil {
		log.Printf("WARN: 测试后清理 MySQL 失败: %v", err)
	} else {
		log.Printf("测试数据已从 MySQL 清理")
	}
	if err := resetRedis(redisAddr); err != nil {
		log.Printf("WARN: 测试后重置 Redis 失败: %v", err)
	}

	log.Printf("PASS: 全部校验通过")
	return 0
}

// ---------------------------------------------------------------------------
// 数据库
// ---------------------------------------------------------------------------

func openDB(dsn string) (*sql.DB, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(10)
	db.SetMaxIdleConns(2)
	db.SetConnMaxLifetime(5 * time.Minute)

	// MySQL 可能尚未就绪，重试等待
	var lastErr error
	for i := 0; i < 60; i++ {
		if err := db.Ping(); err == nil {
			return db, nil
		} else {
			lastErr = err
		}
		time.Sleep(time.Second)
	}
	db.Close()
	return nil, lastErr
}

// resetRedis 清空当前 DB 的所有键。本项目 Redis 只承载限流 / 幂等 / 订单簿快照，
// 均属可重建的缓存或短期状态，FLUSHDB 不会破坏权威数据（权威在 MySQL）。
// 失败时仅返回错误，由调用方决定是否致命。
func resetRedis(addr string) error {
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	defer rdb.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if err := rdb.Ping(ctx).Err(); err != nil {
		return err
	}
	return rdb.FlushDB(ctx).Err()
}

// cleanup 只删除测试自己的行，绝不动 partition_leader_locks（那是运行中引擎选主用的）。
func cleanup(db *sql.DB, users []uuid.UUID) error {
	in := placeholders(len(users))
	args := toArgs(users)

	// 注意外键删除顺序：trades → outbox → orders → accounts → users
	stmts := []struct {
		q    string
		args []any
	}{
		{`DELETE FROM trades WHERE maker_order_id IN (SELECT id FROM orders WHERE user_id IN (` + in + `)) OR taker_order_id IN (SELECT id FROM orders WHERE user_id IN (` + in + `))`, append(append([]any{}, args...), args...)},
		{`DELETE FROM outbox_messages WHERE aggregate_id IN (SELECT id FROM orders WHERE user_id IN (` + in + `))`, args},
		{`DELETE FROM orders WHERE user_id IN (` + in + `)`, args},
		{`DELETE FROM accounts WHERE user_id IN (` + in + `)`, args},
		{`DELETE FROM users WHERE id IN (` + in + `)`, args},
	}
	for _, s := range stmts {
		if _, err := db.Exec(s.q, s.args...); err != nil {
			return err
		}
	}
	return nil
}

func seed(db *sql.DB) (map[string]decimal.Decimal, error) {
	now := time.Now().UnixMilli()
	totals := map[string]decimal.Decimal{}

	type acct struct {
		user uuid.UUID
		cur  string
		bal  string
	}
	accounts := []acct{
		{u1, "USD", "1000000"}, {u1, "BTC", "10"},
		{u2, "USD", "1000000"}, {u2, "BTC", "10"},
	}
	users := map[uuid.UUID]string{
		u1: "u1@e2e.test", u2: "u2@e2e.test",
	}
	for i, u := range batchUsers {
		users[u] = fmt.Sprintf("batch%d@e2e.test", i)
		accounts = append(accounts, acct{u, "USD", "1000000000"}, acct{u, "ETH", "1000000"})
	}

	for u, email := range users {
		if _, err := db.Exec(`INSERT INTO users (id, email, password_hash, created_at, updated_at) VALUES (?,?,?,?,?)`,
			u.String(), email, "e2e-test", now, now); err != nil {
			return nil, fmt.Errorf("插入用户 %s 失败: %w", u, err)
		}
	}
	for _, a := range accounts {
		id, err := uuid.NewV7()
		if err != nil {
			return nil, err
		}
		if _, err := db.Exec(`INSERT INTO accounts (id, user_id, currency, balance, locked, created_at, updated_at) VALUES (?,?,?,?,0,?,?)`,
			id.String(), a.user.String(), a.cur, a.bal, now, now); err != nil {
			return nil, fmt.Errorf("插入账户 %s/%s 失败: %w", a.user, a.cur, err)
		}
		d, err := decimal.NewFromString(a.bal)
		if err != nil {
			return nil, err
		}
		totals[a.cur] = totals[a.cur].Add(d)
	}
	return totals, nil
}

// ---------------------------------------------------------------------------
// HTTP（下单 / 批量下单 / 撤单）
// ---------------------------------------------------------------------------

type placeOrderReq struct {
	UserID   string `json:"user_id"`
	Symbol   string `json:"symbol"`
	Side     string `json:"side"`
	Price    string `json:"price"`
	Quantity string `json:"quantity"`
}

type placeOrderResp struct {
	OrderID string `json:"order_id"`
	Message string `json:"message"`
	Error   string `json:"error"`
}

func doJSON(method, url string, body any, headers map[string]string) (int, []byte, error) {
	var buf io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		buf = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, url, buf)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, data, nil
}

func backoff(attempt int) time.Duration {
	d := time.Duration(1<<uint(attempt)) * 200 * time.Millisecond // 200ms,400ms,...封顶约 6.4s
	if d > 5*time.Second {
		d = 5 * time.Second
	}
	return d
}

func isRetryable(status int) bool {
	return status == http.StatusTooManyRequests || status >= 500
}

// placeOrder 通过网关下单，返回订单 ID。幂等 Key 在多次重试间复用，保证 at-least-once 收敛。
func placeOrder(gw string, userID uuid.UUID, symbol, side, price, qty string) (uuid.UUID, error) {
	body := placeOrderReq{UserID: userID.String(), Symbol: symbol, Side: side, Price: price, Quantity: qty}
	key := uuid.NewString()
	url := gw + "/api/v1/orders"

	var lastErr error
	for attempt := 0; attempt < httpRetryCount; attempt++ {
		status, data, err := doJSON(http.MethodPost, url, body, map[string]string{"Idempotency-Key": key})
		if err != nil {
			lastErr = err
		} else if isRetryable(status) {
			lastErr = fmt.Errorf("status %d: %s", status, data)
		} else if status == http.StatusAccepted {
			var r placeOrderResp
			_ = json.Unmarshal(data, &r)
			if r.OrderID != "" {
				id, err := uuid.Parse(r.OrderID)
				if err != nil {
					return uuid.Nil, fmt.Errorf("解析订单 ID 失败: %s", r.OrderID)
				}
				return id, nil
			}
			return uuid.Nil, fmt.Errorf("下单响应缺少 order_id: %s", data)
		} else {
			return uuid.Nil, fmt.Errorf("下单失败 status=%d body=%s", status, data)
		}
		time.Sleep(backoff(attempt))
	}
	return uuid.Nil, lastErr
}

func mustPlaceOrder(gw string, userID uuid.UUID, symbol, side, price, qty string) uuid.UUID {
	id, err := placeOrder(gw, userID, symbol, side, price, qty)
	if err != nil {
		log.Fatalf("FAIL: 下单失败 (%s %s %s@%s): %v", symbol, side, qty, price, err)
	}
	log.Printf("下单成功: %s %s %s@%s -> %s", symbol, side, qty, price, id)
	return id
}

// cancelOrder 撤单。返回 HTTP 状态码；400（已成交/已取消/不存在）视为已终态不算失败。
func cancelOrder(gw string, orderID, userID uuid.UUID) (int, error) {
	url := gw + "/api/v1/orders/" + orderID.String()
	headers := map[string]string{"X-User-ID": userID.String()}

	var lastErr error
	for attempt := 0; attempt < httpRetryCount; attempt++ {
		status, data, err := doJSON(http.MethodDelete, url, nil, headers)
		if err != nil {
			lastErr = err
		} else if isRetryable(status) {
			lastErr = fmt.Errorf("status %d: %s", status, data)
		} else {
			return status, nil
		}
		time.Sleep(backoff(attempt))
	}
	return 0, lastErr
}

// placeBatchScenario 通过 /orders/batch 下单：每批内 10 个用户各下一单（用户不重复），
// 避免 BatchLockFunds 对同一用户同币种多笔锁定额「覆盖而非累加」的问题。
func placeBatchScenario(gw string) error {
	rng := rand.New(rand.NewSource(42))
	const rounds = 5
	for round := 0; round < rounds; round++ {
		orders := make([]placeOrderReq, 0, len(batchUsers))
		for _, u := range batchUsers {
			orders = append(orders, randomBatchOrder(rng, u))
		}
		if err := batchPlaceOrders(gw, orders); err != nil {
			return err
		}
		log.Printf("批量下单第 %d 批完成（%d 单）", round+1, len(orders))
		time.Sleep(50 * time.Millisecond)
	}
	return nil
}

func randomBatchOrder(rng *rand.Rand, user uuid.UUID) placeOrderReq {
	side := "BUY"
	if rng.Intn(2) == 0 {
		side = "SELL"
	}
	// ETH-USD 价格围绕 3000 上下浮动，数量 0.1~2.0（1 位小数）
	price := 3000 + rng.Intn(201) - 100
	qtyTenths := 1 + rng.Intn(20) // 1..20 => 0.1..2.0
	qty := decimal.New(int64(qtyTenths), -1)
	return placeOrderReq{
		UserID:   user.String(),
		Symbol:   symbolETHUSD,
		Side:     side,
		Price:    fmt.Sprintf("%d", price),
		Quantity: qty.String(),
	}
}

func batchPlaceOrders(gw string, orders []placeOrderReq) error {
	url := gw + "/api/v1/orders/batch"
	key := uuid.NewString()

	var lastErr error
	for attempt := 0; attempt < httpRetryCount; attempt++ {
		status, data, err := doJSON(http.MethodPost, url, orders, map[string]string{"Idempotency-Key": key})
		if err != nil {
			lastErr = err
		} else if isRetryable(status) {
			lastErr = fmt.Errorf("status %d: %s", status, data)
		} else if status == http.StatusAccepted {
			return nil
		} else {
			return fmt.Errorf("批量下单失败 status=%d body=%s", status, data)
		}
		time.Sleep(backoff(attempt))
	}
	return lastErr
}

// ---------------------------------------------------------------------------
// 收敛等待 / 查询
// ---------------------------------------------------------------------------

func countPendingOutbox(db *sql.DB) int {
	var n int
	_ = db.QueryRow(`SELECT COUNT(*) FROM outbox_messages WHERE status = 0`).Scan(&n)
	return n
}

func countNonTerminal(db *sql.DB, users []uuid.UUID) int {
	var n int
	_ = db.QueryRow(`SELECT COUNT(*) FROM orders WHERE user_id IN (`+placeholders(len(users))+`) AND status NOT IN (3,4)`,
		toArgs(users)...).Scan(&n)
	return n
}

func countLockedNonZero(db *sql.DB, users []uuid.UUID) int {
	var n int
	_ = db.QueryRow(`SELECT COUNT(*) FROM accounts WHERE user_id IN (`+placeholders(len(users))+`) AND locked <> 0`,
		toArgs(users)...).Scan(&n)
	return n
}

// waitBatchSettled：outbox 清空且批量用户未成交订单数连续 3 秒稳定，视为撮合收敛。
func waitBatchSettled(db *sql.DB, users []uuid.UUID, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	prev := -1
	stable := 0
	for time.Now().Before(deadline) {
		pending := countPendingOutbox(db)
		n := countNonTerminal(db, users)
		if pending == 0 && n == prev {
			stable++
			if stable >= 3 {
				log.Printf("批量撮合收敛（未成交单 %d）", n)
				return true
			}
		} else {
			stable = 0
		}
		prev = n
		time.Sleep(time.Second)
	}
	return false
}

type unfilledOrder struct {
	ID     uuid.UUID
	UserID uuid.UUID
}

func getUnfilled(db *sql.DB, users []uuid.UUID) ([]unfilledOrder, error) {
	rows, err := db.Query(`SELECT id, user_id FROM orders WHERE user_id IN (`+placeholders(len(users))+`) AND status IN (1,2)`,
		toArgs(users)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []unfilledOrder
	for rows.Next() {
		var o unfilledOrder
		if err := rows.Scan(&o.ID, &o.UserID); err != nil {
			return nil, err
		}
		out = append(out, o)
	}
	return out, rows.Err()
}

// cancelAllUnfilled 撤掉所有未成交单，中间加小延迟避免触发网关 100 req/s 限流。
func cancelAllUnfilled(db *sql.DB, gw string, users []uuid.UUID) error {
	unfilled, err := getUnfilled(db, users)
	if err != nil {
		return err
	}
	log.Printf("待撤单数量: %d", len(unfilled))
	for _, o := range unfilled {
		status, err := cancelOrder(gw, o.ID, o.UserID)
		if err != nil {
			return fmt.Errorf("撤单 %s 失败: %w", o.ID, err)
		}
		if status != http.StatusOK && status != http.StatusBadRequest {
			return fmt.Errorf("撤单 %s 意外状态 %d", o.ID, status)
		}
		time.Sleep(25 * time.Millisecond)
	}
	return nil
}

func waitFinalConverged(db *sql.DB, users []uuid.UUID, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if countPendingOutbox(db) == 0 && countNonTerminal(db, users) == 0 && countLockedNonZero(db, users) == 0 {
			return true
		}
		time.Sleep(500 * time.Millisecond)
	}
	return false
}

// ---------------------------------------------------------------------------
// 校验
// ---------------------------------------------------------------------------

func verify(db *sql.DB, totals map[string]decimal.Decimal, a, b, c, d uuid.UUID) {
	// 1) 确定性场景账户余额（黄金断言）
	checkBalance(db, u1, "USD", "1100000")
	checkBalance(db, u1, "BTC", "8")
	checkBalance(db, u2, "USD", "900000")
	checkBalance(db, u2, "BTC", "12")

	// 2) 确定性场景订单状态
	checkOrderStatus(db, a, statusFilled, "A")
	checkOrderStatus(db, b, statusFilled, "B")
	checkOrderStatus(db, c, statusFilled, "C")
	checkOrderStatus(db, d, statusCanceled, "D")

	// 3) 资产守恒：每个币种 balance+locked 总量 == 播种总量（最终 locked 已归零）
	for cur, want := range totals {
		got, err := sumBalance(db, allUsers, cur)
		if err != nil {
			assert(false, fmt.Sprintf("查询 %s 总量失败: %v", cur, err))
			continue
		}
		assert(got.Equal(want), fmt.Sprintf("%s 资产守恒被破坏: got=%s want=%s", cur, got, want))
	}

	// 4) 所有账户 locked 归零 / 所有订单终态（收敛阶段已保证，这里再断言一次作为最终校验）
	assert(countLockedNonZero(db, allUsers) == 0, "存在未解锁账户 (locked != 0)")
	assert(countNonTerminal(db, allUsers) == 0, "存在非终态订单 (status NOT IN (3,4))")
}

func checkBalance(db *sql.DB, u uuid.UUID, cur, wantStr string) {
	bal, locked, err := getAccount(db, u, cur)
	if err != nil {
		assert(false, fmt.Sprintf("查询 %s/%s 余额失败: %v", u, cur, err))
		return
	}
	want, _ := decimal.NewFromString(wantStr)
	assert(bal.Equal(want), fmt.Sprintf("%s %s balance=%s want=%s", shortID(u), cur, bal, want))
	assert(locked.IsZero(), fmt.Sprintf("%s %s locked=%s want=0", shortID(u), cur, locked))
}

func checkOrderStatus(db *sql.DB, id uuid.UUID, want int, label string) {
	status, err := getOrderStatus(db, id)
	if err != nil {
		assert(false, fmt.Sprintf("查询订单 %s 失败: %v", label, err))
		return
	}
	assert(status == want, fmt.Sprintf("订单 %s status=%d want=%d", label, status, want))
}

func getAccount(db *sql.DB, u uuid.UUID, cur string) (balance, locked decimal.Decimal, err error) {
	var b, l string
	if err = db.QueryRow(`SELECT balance, locked FROM accounts WHERE user_id = ? AND currency = ?`,
		u.String(), cur).Scan(&b, &l); err != nil {
		return
	}
	balance, err = decimal.NewFromString(b)
	if err != nil {
		return
	}
	locked, err = decimal.NewFromString(l)
	return
}

func getOrderStatus(db *sql.DB, id uuid.UUID) (int, error) {
	var status int
	err := db.QueryRow(`SELECT status FROM orders WHERE id = ?`, id.String()).Scan(&status)
	return status, err
}

func sumBalance(db *sql.DB, users []uuid.UUID, currency string) (decimal.Decimal, error) {
	args := append(toArgs(users), currency)
	var s sql.NullString
	err := db.QueryRow(`SELECT SUM(balance) FROM accounts WHERE user_id IN (`+placeholders(len(users))+`) AND currency = ?`,
		args...).Scan(&s)
	if err != nil {
		return decimal.Zero, err
	}
	if !s.Valid {
		return decimal.Zero, nil
	}
	return decimal.NewFromString(s.String)
}

// ---------------------------------------------------------------------------
// 工具函数
// ---------------------------------------------------------------------------

func assert(cond bool, msg string) {
	if !cond {
		failures = append(failures, msg)
		log.Printf("ASSERT FAIL: %s", msg)
	}
}

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func placeholders(n int) string {
	return strings.TrimSuffix(strings.Repeat("?,", n), ",")
}

func toArgs(ids []uuid.UUID) []any {
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id.String()
	}
	return args
}

func shortID(u uuid.UUID) string {
	s := u.String()
	if len(s) > 8 {
		return s[:8]
	}
	return s
}
