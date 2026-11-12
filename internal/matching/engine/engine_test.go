package engine

import (
	"testing"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"
)

func newTestOrder(id, user string, side OrderSide, price, qty int64) *Order {
	return NewOrder(
		uuid.MustParse(id),
		uuid.MustParse(user),
		side,
		decimal.NewFromInt(price),
		decimal.NewFromInt(qty),
	)
}

// 回归测试：撮合循环必须真正扣减数量，否则会死循环且永不成交。
func TestMatchBuyReducesQuantity(t *testing.T) {
	e := NewEngine("BTC-USD")

	// A: 挂卖单 2 @ 50000
	e.Process(newTestOrder("00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-00000000000a", SideSell, 50000, 2))

	// B: 吃买单 1 @ 50000，应与 A 成交 1，B 完全成交
	buy := newTestOrder("00000000-0000-0000-0000-000000000002", "00000000-0000-0000-0000-00000000000b", SideBuy, 50000, 1)
	trades := e.Process(buy)

	if len(trades) != 1 {
		t.Fatalf("期望 1 笔成交，实际 %d 笔", len(trades))
	}
	if !trades[0].Quantity.Equal(decimal.NewFromInt(1)) {
		t.Fatalf("成交数量应为 1，实际 %s", trades[0].Quantity)
	}
	if !buy.Quantity.IsZero() {
		t.Fatalf("B 应完全成交，剩余数量应为 0，实际 %s", buy.Quantity)
	}

	// A 应剩余 1
	ask := e.orderbook.BestAsk()
	if ask == nil || !ask.Quantity.Equal(decimal.NewFromInt(1)) {
		t.Fatalf("A 应剩余 1，实际 %v", ask)
	}

	// C: 吃买单 1 @ 52000，应把 A 剩余 1 吃掉，A 从订单簿移除
	c := newTestOrder("00000000-0000-0000-0000-000000000003", "00000000-0000-0000-0000-00000000000c", SideBuy, 52000, 1)
	trades2 := e.Process(c)
	if len(trades2) != 1 {
		t.Fatalf("C 期望 1 笔成交，实际 %d 笔", len(trades2))
	}
	if e.orderbook.BestAsk() != nil {
		t.Fatalf("A 已完全成交，卖单簿应为空")
	}
}

// 回归测试：价格不交叉不应成交。
func TestNoMatchWhenPriceDoesNotCross(t *testing.T) {
	e := NewEngine("BTC-USD")
	e.Process(newTestOrder("00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-00000000000a", SideSell, 50000, 1))

	buy := newTestOrder("00000000-0000-0000-0000-000000000002", "00000000-0000-0000-0000-00000000000b", SideBuy, 49999, 1)
	trades := e.Process(buy)
	if len(trades) != 0 {
		t.Fatalf("价格不交叉不应成交，实际 %d 笔", len(trades))
	}
	if !buy.Quantity.Equal(decimal.NewFromInt(1)) {
		t.Fatalf("未成交买单应保持原数量 1，实际 %s", buy.Quantity)
	}
}
