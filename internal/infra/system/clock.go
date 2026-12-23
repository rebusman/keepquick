// Package system даёт системные реализации портов времени и случайности.
package system

import (
	"time"

	"keepquick/internal/usecase"
)

// Clock — системное время для сценариев (usecase.Clock).
type Clock struct{}

// NewClock собирает системные часы.
func NewClock() Clock { return Clock{} }

// Now возвращает текущее время.
func (Clock) Now() time.Time { return time.Now() }

var _ usecase.Clock = Clock{}
