package domain

// RecoveryPolicy ограничивает число возвратов по истечению аренды.
type RecoveryPolicy struct {
	MaxReturns int64
}

// RecoveryLimitExceeded — безопасная причина остановки повторяющихся восстановлений.
const RecoveryLimitExceeded = "recovery_limit_exceeded"

// Target выбирает исход восстановления по сохранённому числу возвратов.
func (p RecoveryPolicy) Target(returns int64) JobStatus {
	if p.MaxReturns > 0 && returns >= p.MaxReturns {
		return StatusFailed
	}
	return StatusCreated
}
