package config

func LoadFrom(lookup func(string) (string, bool)) (Config, error) {
	return loadConfig(lookup)
}
