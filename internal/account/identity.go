package account

import "fmt"

type IdentitySpec struct {
	SecretKey    string
	AccountID    string
	AccountName  string
	GroupID      string
	StrategyID   string
	StrategyName string
	ServiceName  string
	Description  string
}

type Identity struct {
	secretKey    string
	accountID    string
	accountName  string
	groupID      string
	strategyID   string
	strategyName string
	serviceName  string
	description  string
}

func NewIdentity(spec IdentitySpec) (Identity, error) {
	required := []struct {
		name  string
		value string
	}{
		{"SecretKey", spec.SecretKey},
		{"AccountID", spec.AccountID},
		{"AccountName", spec.AccountName},
		{"GroupID", spec.GroupID},
		{"StrategyID", spec.StrategyID},
		{"StrategyName", spec.StrategyName},
	}
	for _, field := range required {
		if field.value == "" {
			return Identity{}, fmt.Errorf("account: identity field %s must not be empty", field.name)
		}
	}

	return Identity{
		secretKey:    spec.SecretKey,
		accountID:    spec.AccountID,
		accountName:  spec.AccountName,
		groupID:      spec.GroupID,
		strategyID:   spec.StrategyID,
		strategyName: spec.StrategyName,
		serviceName:  spec.ServiceName,
		description:  spec.Description,
	}, nil
}

func (i Identity) SecretKey() string    { return i.secretKey }
func (i Identity) AccountID() string    { return i.accountID }
func (i Identity) AccountName() string  { return i.accountName }
func (i Identity) GroupID() string      { return i.groupID }
func (i Identity) StrategyID() string   { return i.strategyID }
func (i Identity) StrategyName() string { return i.strategyName }
func (i Identity) ServiceName() string  { return i.serviceName }
func (i Identity) Description() string  { return i.description }
