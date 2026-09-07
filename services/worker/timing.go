package main

import "time"

// TxnTimings — тайминги одной транзакции, снятые часами Go.
//
// T_resp намеренно отсчитывается от возврата BEGIN, а не от Acquire: ожидание
// соединения в пуле — очередь в Go, а не в СУБД, и в T_resp модели не входит.
// Оно наблюдается отдельно через pgxpool EmptyAcquireWaitTime.
type TxnTimings struct {
	TBeginStart   time.Time
	TBeginDone    time.Time
	TLockStart    time.Time
	TLockAcquired time.Time
	TCommitStart  time.Time
	TCommitDone   time.Time

	TResp float64
	THold float64
	TWait float64
	BTrue float64
}

func (t *TxnTimings) Finalize() {
	t.TResp = t.TCommitDone.Sub(t.TBeginDone).Seconds()
	t.THold = t.TCommitDone.Sub(t.TLockAcquired).Seconds()
	t.TWait = t.TLockAcquired.Sub(t.TLockStart).Seconds()

	if t.TResp > 0 {
		t.BTrue = t.TWait / t.TResp
	} else {
		t.BTrue = 0
	}
}
