package service

import (
	"context"
	"errors"
	"time"
)

func (s *Service) DatabaseHealth(ctx context.Context) error {
	if s.db == nil || s.q == nil {
		return &Failure{Code: "DATABASE_UNAVAILABLE", Message: "database health check failed", Cause: errors.New("database unavailable")}
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	healthy, err := s.q.HealthCheck(ctx)
	if err != nil || healthy != 1 {
		return &Failure{Code: "DATABASE_UNAVAILABLE", Message: "database health check failed", Cause: err}
	}
	return nil
}
