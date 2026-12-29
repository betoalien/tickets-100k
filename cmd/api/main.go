package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
)

type ReserveRequest struct {
	EventID string `json:"event_id" binding:"required"`
	ZoneID  string `json:"zone_id"  binding:"required"`
	UserID  string `json:"user_id"  binding:"required"`
	Qty     int    `json:"qty"      binding:"required,min=1,max=4"`
}

type TicketCommand struct {
	EventUUID   string    `json:"event_uuid"`
	EventID     string    `json:"event_id"`
	ZoneID      string    `json:"zone_id"`
	UserID      string    `json:"user_id"`
	Qty         int       `json:"qty"`
	RequestedAt time.Time `json:"requested_at"`
}

func main() {
	r := gin.New()
	rdb := redis.NewClient(&redis.Options{
		Addr:     "localhost:6379",
		Password: "",
		DB:       0,
	})
	writer := &kafka.Writer{
		Addr:         kafka.TCP("localhost:9092"),
		Topic:        "ticket-commands",
		Balancer:     &kafka.Hash{},
		BatchTimeout: 10 * time.Millisecond,
		RequiredAcks: kafka.RequireOne,
	}
	defer func() {
		if err := writer.Close(); err != nil {
			log.Printf("failed to close kafka writer: %v", err)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		<-ctx.Done()
		_ = writer.Close()
		_ = rdb.Close()
	}()

	r.Use(gin.Recovery())
	r.GET("/health", func(c *gin.Context) {
		if err := rdb.Ping(c.Request.Context()).Err(); err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"status": "redis down", "error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})

	r.POST("/reservations", func(c *gin.Context) {
		var req ReserveRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}

		key := fmt.Sprintf("idem:%s:%s:%s", req.EventID, req.ZoneID, req.UserID)
		ok, err := rdb.SetNX(c.Request.Context(), key, "1", 15*time.Second).Result()
		if err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "redis unavailable"})
			return
		}
		if !ok {
			c.JSON(http.StatusConflict, gin.H{"error": "duplicate reservation request"})
			return
		}

		cmd := TicketCommand{
			EventUUID:   fmt.Sprintf("%d", time.Now().UTC().UnixNano()),
			EventID:     req.EventID,
			ZoneID:      req.ZoneID,
			UserID:      req.UserID,
			Qty:         req.Qty,
			RequestedAt: time.Now().UTC(),
		}

		payload, err := json.Marshal(cmd)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to encode command"})
			return
		}

		if err := writer.WriteMessages(c.Request.Context(), kafka.Message{
			Key:   []byte(req.ZoneID),
			Value: payload,
		}); err != nil {
			_ = rdb.Del(c.Request.Context(), key).Err()
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "kafka unavailable"})
			return
		}

		c.JSON(http.StatusAccepted, gin.H{
			"status":        "reservation accepted",
			"requestted_at": time.Now().UTC(),
			"data":          req,
		})
	})

	r.Run(":8080")
}
