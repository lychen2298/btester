package matcher

import (
	"sort"
)

type Side int

const (
	Buy  Side = 1
	Sell Side = 2
)

type Order struct {
	InstitutionCode string
	TraderCode      string
	ClientOrderID   string
	SystemOrderID   string
	InstrumentCode  string
	Side            Side
	Price           int64
	Quantity        int64
	LeavesQuantity  int64
	Seq             int64
}

type Trade struct {
	BuyOrderID  string
	SellOrderID string
	Price       int64
	Quantity    int64
}

type Top struct {
	BestBidPrice int64
	BestBidQty   int64
	BestAskPrice int64
	BestAskQty   int64
}

type Book struct {
	InstrumentCode string
	Bids           []*Order
	Asks           []*Order
	OrdersByID     map[string]*Order
	nextSeq        int64
}

func NewBook(instrument string) *Book {
	return &Book{InstrumentCode: instrument, OrdersByID: map[string]*Order{}}
}

// Add matches the incoming order against the opposite book, then rests any remaining quantity.
func (b *Book) Add(o *Order) []Trade {
	b.nextSeq++
	o.Seq = b.nextSeq
	o.LeavesQuantity = o.Quantity
	var trades []Trade
	if o.Side == Buy {
		for o.LeavesQuantity > 0 && len(b.Asks) > 0 && b.Asks[0].Price <= o.Price {
			resting := b.Asks[0]
			qty := min(o.LeavesQuantity, resting.LeavesQuantity)
			trades = append(trades, Trade{BuyOrderID: o.ClientOrderID, SellOrderID: resting.ClientOrderID, Price: resting.Price, Quantity: qty})
			o.LeavesQuantity -= qty
			resting.LeavesQuantity -= qty
			if resting.LeavesQuantity == 0 {
				delete(b.OrdersByID, resting.ClientOrderID)
				b.Asks = b.Asks[1:]
			}
		}
		if o.LeavesQuantity > 0 {
			b.Bids = append(b.Bids, o)
			b.OrdersByID[o.ClientOrderID] = o
			// Buy book priority: higher price first, then lower sequence for FIFO.
			sort.SliceStable(b.Bids, func(i, j int) bool {
				if b.Bids[i].Price == b.Bids[j].Price {
					return b.Bids[i].Seq < b.Bids[j].Seq
				}
				return b.Bids[i].Price > b.Bids[j].Price
			})
		}
		return trades
	}
	for o.LeavesQuantity > 0 && len(b.Bids) > 0 && b.Bids[0].Price >= o.Price {
		resting := b.Bids[0]
		qty := min(o.LeavesQuantity, resting.LeavesQuantity)
		trades = append(trades, Trade{BuyOrderID: resting.ClientOrderID, SellOrderID: o.ClientOrderID, Price: resting.Price, Quantity: qty})
		o.LeavesQuantity -= qty
		resting.LeavesQuantity -= qty
		if resting.LeavesQuantity == 0 {
			delete(b.OrdersByID, resting.ClientOrderID)
			b.Bids = b.Bids[1:]
		}
	}
	if o.LeavesQuantity > 0 {
		b.Asks = append(b.Asks, o)
		b.OrdersByID[o.ClientOrderID] = o
		// Sell book priority: lower price first, then lower sequence for FIFO.
		sort.SliceStable(b.Asks, func(i, j int) bool {
			if b.Asks[i].Price == b.Asks[j].Price {
				return b.Asks[i].Seq < b.Asks[j].Seq
			}
			return b.Asks[i].Price < b.Asks[j].Price
		})
	}
	return trades
}

func (b *Book) Cancel(clientOrderID string) (*Order, bool) {
	o := b.OrdersByID[clientOrderID]
	if o == nil {
		return nil, false
	}
	delete(b.OrdersByID, clientOrderID)
	if o.Side == Buy {
		b.Bids = removeOrder(b.Bids, clientOrderID)
	} else {
		b.Asks = removeOrder(b.Asks, clientOrderID)
	}
	o.LeavesQuantity = 0
	return o, true
}

func (b *Book) Top() Top {
	var t Top
	if len(b.Bids) > 0 {
		t.BestBidPrice = b.Bids[0].Price
		t.BestBidQty = b.Bids[0].LeavesQuantity
	}
	if len(b.Asks) > 0 {
		t.BestAskPrice = b.Asks[0].Price
		t.BestAskQty = b.Asks[0].LeavesQuantity
	}
	return t
}

func removeOrder(in []*Order, id string) []*Order {
	for i, o := range in {
		if o.ClientOrderID == id {
			copy(in[i:], in[i+1:])
			return in[:len(in)-1]
		}
	}
	return in
}

func min(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}
