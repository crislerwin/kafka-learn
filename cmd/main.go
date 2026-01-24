package main

import (
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/crislerwin/kafka-learn/internal/consumer"
	"github.com/crislerwin/kafka-learn/internal/producer"
	"github.com/crislerwin/kafka-learn/internal/shared"
)

type Server struct {
	producer *producer.KafkaProducer
	consumer *consumer.KafkaConsumer
	msgCH    chan string
}

func NewServer() *Server {
	msgCH := make(chan string, 64)

	c, err := consumer.NewKafkaConsumer(msgCH)
	if err != nil {
		panic(err)
	}
	cfg := shared.NewKafkaConfig()
	return &Server{
		producer: producer.NewKafkaProducer(cfg.Topic),
		consumer: c,
		msgCH:    msgCH,
	}
}

func (s *Server) produceMsg(done <-chan struct{}, workerID int) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	id := 0
	for {
		select {
		case <-done:
			return
		case t := <-ticker.C:
			msg := fmt.Sprintf("Hello from kafka, msgID = %d, workerID = %d ts = %s", id, workerID, t.Format("15:20:20"))
			s.producer.Produce(msg, fmt.Sprintf("my-key-%d", id))
			id++
		}
	}
}

func (s *Server) handleMsg(workerID int, msg string) {
	fmt.Printf("worker = %d received msg = %s\n", workerID, msg)
}

func (s *Server) Close() {
	s.producer.Close()
	s.consumer.Close()
	close(s.msgCH)
}

func (s Server) msgWorkers(numWorkers int, msg string) {

	for i := range numWorkers {
		s.handleMsg(i, msg)
	}
}
func main() {
	s := NewServer()
	done := make(chan struct{})

	// Setup signal handler for graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	for i := range 10 {
		go s.produceMsg(done, i)

	}

	go func() {
		<-sigChan
		fmt.Println("\nShutting down...")
		close(done)
		s.Close()
		os.Exit(0)
	}()

	for msg := range s.msgCH {
		go s.msgWorkers(4, msg)
	}
}
