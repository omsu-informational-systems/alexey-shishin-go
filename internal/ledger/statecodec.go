package ledger

import "fmt"

type StateCodec interface {
	Encode(strategyName string, state State) ([]byte, error)
	Decode(strategyName string, data []byte) (State, error)
}

type StateCodecRegistry map[string]StateCodec

func (r StateCodecRegistry) codecFor(strategyName string) (StateCodec, error) {
	codec, ok := r[strategyName]
	if !ok {
		return nil, fmt.Errorf("ledger: no state codec registered for strategy %q", strategyName)
	}

	return codec, nil
}

func (r StateCodecRegistry) Encode(strategyName string, state State) ([]byte, error) {
	codec, err := r.codecFor(strategyName)
	if err != nil {
		return nil, err
	}

	return codec.Encode(strategyName, state)
}

func (r StateCodecRegistry) Decode(strategyName string, data []byte) (State, error) {
	codec, err := r.codecFor(strategyName)
	if err != nil {
		return nil, err
	}

	return codec.Decode(strategyName, data)
}
