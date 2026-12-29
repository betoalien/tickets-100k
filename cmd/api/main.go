package main

import (
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
)

type ReserveRequest struct {
	EventID string `json:"event_id" binding:"required"`
	ZoneID  string `json:"zone_id"  binding:"required"`
	UserID  string `json:"user_id"  binding:"required"`
	Qty     int    `json:"qty"      binding:"required,min=1,max=4"`
}

func main() {
	r := gin.New()
	r.Use(gin.Recovery())

	r.GET("/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})

	r.POST("/reservations", func(c *gin.Context) {
		var req ReserveRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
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
