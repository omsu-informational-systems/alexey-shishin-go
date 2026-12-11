package broker

type LivenessRecorder interface {
	Record(error)
}

func recordIfSet(l LivenessRecorder, err error) {
	if l != nil {
		l.Record(err)
	}
}
