package order

import (
	"testing"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"
)

// 回归测试：同一用户同币种的多笔账户变动必须累加，而不是只保留第一笔。
// 之前的实现写入了 map 值的副本，导致 2..N 笔更新被静默丢弃。
func TestAggregateAndSortAccountUpdateAccumulates(t *testing.T) {
	uid := uuid.MustParse("00000000-0000-0000-0000-000000000010")

	updates := []AccountUpdate{
		{UserID: uid, Currency: "USD", Amount: decimal.NewFromInt(-2953), Unlock: decimal.NewFromInt(2953)},
		{UserID: uid, Currency: "USD", Amount: decimal.NewFromInt(-41314), Unlock: decimal.NewFromInt(41314)},
		{UserID: uid, Currency: "ETH", Amount: decimal.NewFromInt(1), Unlock: decimal.Zero},
		{UserID: uid, Currency: "ETH", Amount: decimal.NewFromInt(14), Unlock: decimal.Zero},
	}

	got := aggregateAndSortAccountUpdate(updates)

	usd := findByCurrency(got, "USD")
	eth := findByCurrency(got, "ETH")

	if usd == nil {
		t.Fatalf("缺少 USD 聚合结果")
	}
	if !usd.Amount.Equal(decimal.NewFromInt(-44267)) {
		t.Fatalf("USD Amount 应累加为 -44267，实际 %s", usd.Amount)
	}
	if !usd.Unlock.Equal(decimal.NewFromInt(44267)) {
		t.Fatalf("USD Unlock 应累加为 44267，实际 %s", usd.Unlock)
	}

	if eth == nil {
		t.Fatalf("缺少 ETH 聚合结果")
	}
	if !eth.Amount.Equal(decimal.NewFromInt(15)) {
		t.Fatalf("ETH Amount 应累加为 15，实际 %s", eth.Amount)
	}
}

func findByCurrency(updates []AccountUpdate, currency string) *AccountUpdate {
	for i := range updates {
		if updates[i].Currency == currency {
			return &updates[i]
		}
	}
	return nil
}
