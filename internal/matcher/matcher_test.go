package matcher

import "testing"

func TestFullAndPartialMatch(t *testing.T) {
	book := NewBook("BOND0001")
	book.Add(&Order{ClientOrderID: "S1", Side: Sell, Price: 100, Quantity: 100})
	trades := book.Add(&Order{ClientOrderID: "B1", Side: Buy, Price: 100, Quantity: 60})
	if len(trades) != 1 || trades[0].Quantity != 60 {
		t.Fatalf("partial trade mismatch: %#v", trades)
	}
	if book.OrdersByID["S1"].LeavesQuantity != 40 {
		t.Fatalf("expected sell leaves 40")
	}
	trades = book.Add(&Order{ClientOrderID: "B2", Side: Buy, Price: 101, Quantity: 40})
	if len(trades) != 1 || trades[0].Quantity != 40 {
		t.Fatalf("full trade mismatch: %#v", trades)
	}
	if _, ok := book.OrdersByID["S1"]; ok {
		t.Fatalf("filled order still active")
	}
}

func TestPriceAndTimePriority(t *testing.T) {
	book := NewBook("BOND0001")
	book.Add(&Order{ClientOrderID: "B100-A", Side: Buy, Price: 100, Quantity: 10})
	book.Add(&Order{ClientOrderID: "B101", Side: Buy, Price: 101, Quantity: 10})
	book.Add(&Order{ClientOrderID: "B100-B", Side: Buy, Price: 100, Quantity: 10})
	trades := book.Add(&Order{ClientOrderID: "S", Side: Sell, Price: 100, Quantity: 30})
	if got := []string{trades[0].BuyOrderID, trades[1].BuyOrderID, trades[2].BuyOrderID}; got[0] != "B101" || got[1] != "B100-A" || got[2] != "B100-B" {
		t.Fatalf("priority mismatch: %#v", got)
	}
}

func TestCancelActiveOrder(t *testing.T) {
	book := NewBook("BOND0001")
	book.Add(&Order{ClientOrderID: "B1", Side: Buy, Price: 100, Quantity: 10})
	if _, ok := book.Cancel("B1"); !ok {
		t.Fatalf("cancel failed")
	}
	if len(book.OrdersByID) != 0 {
		t.Fatalf("cancelled order still active")
	}
}
