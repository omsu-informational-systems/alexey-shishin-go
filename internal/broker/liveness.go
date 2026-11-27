package broker

type livenessRecorder interface {
	Record(error)
}

func recordIfSet(l livenessRecorder, err error) {
	if l != nil {
		l.Record(err)
	}
}
