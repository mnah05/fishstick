package handler

import "github.com/fishstick/internal/service"

type Handler struct{ svc *service.Service }

func New(svc *service.Service) *Handler {
	return &Handler{svc: svc}
}
