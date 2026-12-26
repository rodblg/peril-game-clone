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

	rabbitCh, err := conn.Channel()
	if err != nil {
		fmt.Println("err publisher:", err)
	}

	username, err := gamelogic.ClientWelcome()
	if err != nil {
		fmt.Println("err client welcome:", err)
	}

	queueName := strings.Join([]string{routing.PauseKey, username}, ".")
	armyMovesKey := "army_moves.*"

	gameState := gamelogic.NewGameState(username)

	err = pubsub.SubscribeJSON(conn, routing.ExchangePerilTopic, queueName, armyMovesKey, "transient", handlerMove(gameState))
	if err != nil {
		fmt.Println("error in move subscriber: ", err)
	}
	err = pubsub.SubscribeJSON(conn, routing.ExchangePerilDirect, queueName, routing.PauseKey, "transient", handlerPause(gameState))
	if err != nil {
		fmt.Println("error in stop subscriber: ", err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			input := gamelogic.GetInput()

			if len(input) == 0 {
				continue
			}

			switch input[0] {
			case "spawn":
				err := gameState.CommandSpawn(input)
				if err != nil {
					fmt.Println(err.Error())
				}
			case "move":
				move, err := gameState.CommandMove(input)
				if err != nil {
					fmt.Println(err.Error())
				}
				key := "army_moves." + username
				err = pubsub.PublishJSON(rabbitCh, routing.ExchangePerilTopic, key, move)
				if err != nil {
					fmt.Println("err in move command: ", err.Error())
					continue
				}
				fmt.Println("the move was published successfully")
			case "status":
				gameState.CommandStatus()
			case "help":
				gamelogic.PrintClientHelp()
			case "spam":
				fmt.Println("Spamming not allowed yet!")
			case "quit":
				gamelogic.PrintQuit()
				return
			default:
				fmt.Println("couldn't understand the command... try again")
			}
		}

	}()

	signalChan := make(chan os.Signal, 1)
	signal.Notify(signalChan, os.Interrupt)

	select {
	case <-signalChan:
		fmt.Println("Signal to exit program received...")
	case <-done:
		fmt.Print("Quit command received\n")
	}

	fmt.Println("Closing client...")

}

func handlerPause(gs *gamelogic.GameState) func(routing.PlayingState) pubsub.AckType {
	defer fmt.Print("> ")

	// pauseFunc := func(ps routing.PlayingState)(pubsub.AckType){
	// 	gs.HandlePause(routing.PlayingState{IsPaused: ps.IsPaused})
	// 	return pubsub.Ack}

	return func(ps routing.PlayingState) pubsub.AckType {
		gs.HandlePause(routing.PlayingState{IsPaused: ps.IsPaused})
		return pubsub.Ack
	}
}

func handlerMove(gs *gamelogic.GameState) func(gamelogic.ArmyMove) pubsub.AckType {
	defer fmt.Print("> ")

	return func(move gamelogic.ArmyMove) pubsub.AckType {
		var ackType pubsub.AckType = pubsub.NackDiscard
		outcome := gs.HandleMove(move)
		if outcome == gamelogic.MoveOutComeSafe || outcome == gamelogic.MoveOutcomeMakeWar {
			ackType = pubsub.Ack
		}
		return ackType
	}
}
