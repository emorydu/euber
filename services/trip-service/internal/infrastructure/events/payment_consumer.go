package events

import (
	"github.com/emorydu/euber/services/trip-service/internal/domain"
	"github.com/emorydu/euber/shared/messaging"
)

type paymentConsumer struct {
	rabbitmq *messaging.RabbitMQ
	service  domain.TripService
}

func NewPaymentConsumer(rabbitmq *messaging.RabbitMQ, service domain.TripService) *paymentConsumer {
	return &paymentConsumer{
		rabbitmq: rabbitmq,
		service:  service,
	}
}

func (c *paymentConsumer) Listen() {
	// TODO
}
