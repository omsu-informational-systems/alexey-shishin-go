package accounttest

import "github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/account"

func Identity() account.Identity {
	return IdentityWith(account.IdentitySpec{})
}

func IdentityWith(overrides account.IdentitySpec) account.Identity {
	spec := mergeIdentitySpec(overrides)

	identity, err := account.NewIdentity(spec)
	if err != nil {
		panic(err)
	}

	return identity
}

func mergeIdentitySpec(overrides account.IdentitySpec) account.IdentitySpec {
	spec := account.IdentitySpec{
		SecretKey:    "secret-xyz",
		AccountID:    "acc-1",
		AccountName:  "Test Account",
		GroupID:      "group-1",
		StrategyID:   "strat-1",
		StrategyName: "Test Strategy",
		ServiceName:  "vwap-reversion",
		Description:  "",
	}

	spec = mergeIdentitySpecCore(spec, overrides)

	return mergeIdentitySpecExtra(spec, overrides)
}

func mergeIdentitySpecCore(spec, overrides account.IdentitySpec) account.IdentitySpec {
	if overrides.SecretKey != "" {
		spec.SecretKey = overrides.SecretKey
	}

	if overrides.AccountID != "" {
		spec.AccountID = overrides.AccountID
	}

	if overrides.AccountName != "" {
		spec.AccountName = overrides.AccountName
	}

	if overrides.GroupID != "" {
		spec.GroupID = overrides.GroupID
	}

	return spec
}

func mergeIdentitySpecExtra(spec, overrides account.IdentitySpec) account.IdentitySpec {
	if overrides.StrategyID != "" {
		spec.StrategyID = overrides.StrategyID
	}

	if overrides.StrategyName != "" {
		spec.StrategyName = overrides.StrategyName
	}

	if overrides.ServiceName != "" {
		spec.ServiceName = overrides.ServiceName
	}

	if overrides.Description != "" {
		spec.Description = overrides.Description
	}

	return spec
}
