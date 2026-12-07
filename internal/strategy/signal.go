package strategy

type Signal string

const (
	SignalHold Signal = "HOLD"
	SignalBuy  Signal = "BUY"
	SignalSell Signal = "SELL"
)

type DataQuality string

const (
	DataQualityOK       DataQuality = "OK"
	DataQualityDegraded DataQuality = "DEGRADED"
)

type PositionEffect string

const (
	PositionEffectClose PositionEffect = "CLOSE"
)

type Rule string

const (
	MetadataKeyPositionEffect = "positionEffect"
	MetadataKeyTargetPosition = "targetPosition"
)
