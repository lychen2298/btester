package protocol

const (
	TypeQuoteRequest      uint16 = 1
	TypeCancelRequest     uint16 = 2
	TypeSubscribeRequest  uint16 = 3
	TypeOrderAck          uint16 = 101
	TypeCancelAck         uint16 = 102
	TypeTradeResponse     uint16 = 103
	TypeMarketDataUpdate  uint16 = 201
)

var MessageTypeByName = map[string]uint16{
	"trading.v1.QuoteRequest":      TypeQuoteRequest,
	"trading.v1.CancelRequest":     TypeCancelRequest,
	"trading.v1.SubscribeRequest":  TypeSubscribeRequest,
	"trading.v1.OrderAck":          TypeOrderAck,
	"trading.v1.CancelAck":         TypeCancelAck,
	"trading.v1.TradeResponse":     TypeTradeResponse,
	"trading.v1.MarketDataUpdate":  TypeMarketDataUpdate,
}

var NameByMessageType = map[uint16]string{
	TypeQuoteRequest:     "trading.v1.QuoteRequest",
	TypeCancelRequest:    "trading.v1.CancelRequest",
	TypeSubscribeRequest: "trading.v1.SubscribeRequest",
	TypeOrderAck:         "trading.v1.OrderAck",
	TypeCancelAck:        "trading.v1.CancelAck",
	TypeTradeResponse:    "trading.v1.TradeResponse",
	TypeMarketDataUpdate: "trading.v1.MarketDataUpdate",
}
