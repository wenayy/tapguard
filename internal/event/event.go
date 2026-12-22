// Package event defines the wire format shared by the generator and the stream job.
package event

// SchemaVersion is bumped only for breaking changes. Consumers send any
// version they do not know to the dead letter topic instead of guessing.
const SchemaVersion = 1

const (
	ChannelPOS  = "POS"
	ChannelATM  = "ATM"
	ChannelEcom = "ECOM"
)

// Transaction is one card authorisation. Amounts are integers in the minor
// unit (paise) so money never touches floating point. The card number itself
// never enters the pipeline, only its token.
type Transaction struct {
	SchemaVersion int     `json:"schema_version"`
	TxnID         string  `json:"txn_id"`
	CardToken     string  `json:"card_token"`
	MerchantID    string  `json:"merchant_id"`
	MCC           string  `json:"mcc"`
	AmountMinor   int64   `json:"amount_minor"`
	Currency      string  `json:"currency"`
	Channel       string  `json:"channel"`
	Lat           float64 `json:"lat"`
	Lon           float64 `json:"lon"`
	EventTimeMs   int64   `json:"event_time_ms"`
}

// Label is the ground truth for one fraudulent transaction. Labels are written
// separately and are never visible to the detection job.
type Label struct {
	TxnID      string `json:"txn_id"`
	CampaignID string `json:"campaign_id"`
	Scenario   string `json:"scenario"`
}
