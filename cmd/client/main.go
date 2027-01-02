package main

import (
	"os"
	"os/signal"
	"strconv"
	"strings"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/gamelogic"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"

	"fmt"
	"time"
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

	stopQueueName := strings.Join([]string{routing.PauseKey, username}, ".")
	moveQueueName := strings.Join([]string{"army_move", username}, ".")
	armyMovesKey := "army_moves.*"
	warKey := strings.Join([]string{routing.WarRecognitionsPrefix, username}, ".")

	gameState := gamelogic.NewGameState(username)

	err = pubsub.SubscribeJSON(conn, routing.ExchangePerilTopic, moveQueueName, armyMovesKey, "transient", handlerMove(gameState, rabbitCh))
	if err != nil {
		fmt.Println("error in move subscriber: ", err)
	}

	err = pubsub.SubscribeJSON(conn, routing.ExchangePerilTopic, "war", warKey, "durable", handlerWar(gameState, rabbitCh))
	if err != nil {
		fmt.Println("error in war subscriber: ", err)
	}
	err = pubsub.SubscribeJSON(conn, routing.ExchangePerilDirect, stopQueueName, routing.PauseKey, "transient", handlerPause(gameState))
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
				if len(input) > 1 {
					duration := input[1]
					intDuration, err := strconv.Atoi(duration)
					if err != nil {
						fmt.Println("invalid duration: ", err.Error())
						continue
					}
					for i := 0; i <= intDuration; i++ {
						msg := gamelogic.GetMaliciousLog()
						publishGamelog(gameState, rabbitCh, msg)

					}

				}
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

func handlerMove(gs *gamelogic.GameState, ch *amqp.Channel) func(gamelogic.ArmyMove) pubsub.AckType {
	defer fmt.Print("> ")

	return func(move gamelogic.ArmyMove) pubsub.AckType {

		switch gs.HandleMove(move) {
		case gamelogic.MoveOutComeSafe:
			return pubsub.Ack
		case gamelogic.MoveOutcomeMakeWar:
			warKey := strings.Join([]string{routing.WarRecognitionsPrefix, gs.GetUsername()}, ".")
			warVal := gamelogic.RecognitionOfWar{
				Attacker: move.Player,
				Defender: gs.GetPlayerSnap(),
			}
			err := pubsub.PublishJSON(ch, routing.ExchangePerilTopic, warKey, warVal)
			if err != nil {
				fmt.Println("error while publishing recognition of war: ", err.Error())
				return pubsub.NackRequeue
			}
			return pubsub.Ack
		default:
			return pubsub.NackDiscard
		}

	}
}

func handlerWar(gs *gamelogic.GameState, ch *amqp.Channel) func(gamelogic.RecognitionOfWar) pubsub.AckType {
	defer fmt.Print("> ")

	return func(rw gamelogic.RecognitionOfWar) pubsub.AckType {

		var quStatus pubsub.AckType
		var logMessage string

		outcome, winner, loser := gs.HandleWar(rw)
		switch outcome {
		case gamelogic.WarOutcomeNotInvolved:
			quStatus = pubsub.NackRequeue
		case gamelogic.WarOutcomeNoUnits:
			quStatus = pubsub.NackDiscard
		case gamelogic.WarOutcomeOpponentWon:
			quStatus = pubsub.Ack
			logMessage = fmt.Sprintf("%s won a war against %s", winner, loser)
		case gamelogic.WarOutcomeYouWon:
			quStatus = pubsub.Ack
			logMessage = fmt.Sprintf("%s won a war against %s", winner, loser)
		case gamelogic.WarOutcomeDraw:
			quStatus = pubsub.Ack
			logMessage = fmt.Sprintf("A war between %s and %s resulted in a draw", winner, loser)
		default:
			fmt.Println("error in war outcome")
			quStatus = pubsub.NackDiscard
		}

		if logMessage != "" {
			err := publishGamelog(gs, ch, logMessage)
			if err != nil {
				fmt.Println("error in gamelog publishing: ", err)
				quStatus = pubsub.NackRequeue
			}
		}

		return quStatus
	}
}

func publishGamelog(gs *gamelogic.GameState, ch *amqp.Channel, msg string) error {
	username := gs.GetUsername()
	gl := routing.GameLog{
		CurrentTime: time.Now(),
		Message:     msg,
		Username:    username,
	}

	routingKey := strings.Join([]string{routing.GameLogSlug, username}, ".")

	err := pubsub.PublishGob(ch, routing.ExchangePerilTopic, routingKey, gl)
	if err != nil {
		return err
	}
	return nil
}
