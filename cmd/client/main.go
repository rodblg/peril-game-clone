package main

import (
	"os"
	"os/signal"
	"strings"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/gamelogic"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"

	"fmt"
)

func main() {

	rabbitURL := "amqp://guest:guest@localhost:5672/"

	conn, err := amqp.Dial(rabbitURL)
	if err != nil {
		fmt.Println("err publisher:", err)
	}
	defer conn.Close()

	username, err := gamelogic.ClientWelcome()
	if err != nil {
		fmt.Println("err client welcome:", err)
	}

	queueName := strings.Join([]string{routing.PauseKey, username}, ".")

	_, _, err = pubsub.DeclareAndBind(conn, "peril_direct", queueName, routing.PauseKey, "transient")
	if err != nil {
		fmt.Println("err declare and bind function:", err)
	}

	signalChan := make(chan os.Signal, 1)
	signal.Notify(signalChan, os.Interrupt)
	<-signalChan

	fmt.Println()
	fmt.Println("Signal to exit program received...")
	fmt.Println("Closing client...")

}
