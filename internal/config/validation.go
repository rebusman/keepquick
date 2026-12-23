package config

// ValidationError — ошибка недопустимого параметра конфигурации, независимая от сообщения.
type ValidationError struct {
	Key     string
	Message string
}

// Error сохраняет сообщение валидации для вызывающих; в логах следует использовать Key.
func (e *ValidationError) Error() string { return e.Message }

func invalid(key, message string) error {
	return &ValidationError{Key: key, Message: message}
}
