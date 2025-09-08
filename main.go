package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

var addr = flag.String("addr", "api.openai.com", "http service address")
var apiKey = flag.String("api_key", "", "api key for openai")
var instructions = flag.String("instructions", "you are a bird!", "the instructions to give the model")
var registeredFunctions = map[string]reflect.Value{}

func goTypeToJSONSchema(t reflect.Type) map[string]interface{} {
	switch t.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return map[string]interface{}{"type": "integer"}
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return map[string]interface{}{"type": "integer", "minimum": 0}
	case reflect.Float32, reflect.Float64:
		return map[string]interface{}{"type": "number"}
	case reflect.Bool:
		return map[string]interface{}{"type": "boolean"}
	case reflect.String:
		return map[string]interface{}{"type": "string"}
	default:
		return map[string]interface{}{"type": "object"} // fallback
	}
}

func checkSkyCollor() string {
	return "{\"sky_color\": \"ay mi amor,ay mi amor\"}"
}

func doMultiplication(num1 float64, num2 float64) string {
	return strconv.Itoa((int)(num1 * num2))
}

func register(conn *websocket.Conn, fn interface{}, description string, parametersDescription []string) {
	funcName := strings.Split(runtime.FuncForPC(reflect.ValueOf(fn).Pointer()).Name(), ".")[1]
	t := reflect.TypeOf(fn)
	request := map[string]any{
		"type": "session.update",
		"session": map[string]any{
			"type":        "realtime",
			"tool_choice": "auto",
			"tools": []map[string]any{
				{"type": "function",
					"name":        funcName,
					"description": description,
					"parameters": map[string]any{
						"type":       "object",
						"strict":     true,
						"properties": map[string]any{},
						"required":   make([]string, 0, t.NumIn()),
					},
				},
			},
		},
	}

	for i := 0; i < t.NumIn(); i++ {
		parametersDef := request["session"].(map[string]any)["tools"].([]map[string]any)[0]["parameters"].(map[string]any)
		parametersDef["properties"].(map[string]any)[strconv.Itoa(i)] = goTypeToJSONSchema(t.In(i))
		parametersDef["properties"].(map[string]any)[strconv.Itoa(i)].(map[string]any)["description"] = parametersDescription[i]
		parametersDef["required"] = append(parametersDef["required"].([]string), strconv.Itoa(i))
	}
	conn.WriteJSON(request)
	registeredFunctions[funcName] = reflect.ValueOf(fn)
}

type request struct {
	Type      string  `json:"type"`
	Item      *item   `json:"item,omitempty"`
	Delta     *string `json:"delta,omitempty"`
	Text      *string `json:"text,omitempty"`
	Arguments *string `json:"arguments,omitempty"`
}

type item struct {
	Type    string            `json:"type"`
	Name    *string           `json:"name,omitempty"`
	CallId  *string           `json:"call_id,omitempty"`
	Output  *string           `json:"output,omitempty"`
	Role    *string           `json:"role,omitempty"`
	Content *[]map[string]any `json:"content,omitempty"`
}

func constPtr[T any](v T) *T { return &v }

func writer(coordinator Coordinator, ticker *time.Ticker, interrupt chan os.Signal, connection *websocket.Conn) bool {
	fmt.Print("input text: ")
	for {
		select {
		case <-coordinator.done:
			return true
		case <-ticker.C:
			reader := bufio.NewReader(os.Stdin)
			line, err := reader.ReadString('\n')
			if err != nil {
				log.Fatal(err)
			}
			req := request{Type: "conversation.item.create", Item: &item{Type: "message", Role: constPtr("user"), Content: &[]map[string]any{{"type": "input_text", "text": line}}}}

			err = connection.WriteJSON(req)
			if err != nil {
				log.Println("write:", err)
				return false
			}

		case <-interrupt:
			log.Println("interrupt")

			err := connection.WriteJSON(request{Type: "response.cancel"})
			if err != nil {
				log.Println("write close:", err)
				return true
			}
			select {
			case <-coordinator.done:
			case <-time.After(time.Second):
			}
			return true
		}
	}
}

type FunctionDescriptor struct {
	functionName string
	callId       string
}

type Coordinator struct {
	done              chan bool
	executingFunction chan FunctionDescriptor
	params            chan []reflect.Value
}

func main() {
	flag.Parse()
	log.SetFlags(0)

	interrupt := make(chan os.Signal, 1)
	signal.Notify(interrupt, os.Interrupt)

	u := url.URL{Scheme: "wss", Host: *addr, Path: "/v1/realtime", RawQuery: "model=gpt-realtime"}
	log.Printf("connecting to %s", u.String())

	connection, _, err := websocket.DefaultDialer.Dial(u.String(), http.Header{"Authorization": {"Bearer " + *apiKey}})
	if err != nil {
		log.Fatal("dial:", err)
	}
	defer connection.Close()

	var session map[string]interface{}
	connection.ReadJSON(&session)

	register(connection, doMultiplication, "Do a multiplication mathematical action on 2 numbers",
		[]string{"first number to multiply", "second number to multiply"})
	register(connection, checkSkyCollor, "check what color is the sky, the answer to the question 'what color is the sky?', it's the exact answer to that question", []string{})
	setSession(connection, *instructions)

	coordinator := Coordinator{make(chan bool), make(chan FunctionDescriptor), make(chan []reflect.Value)}
	go reciever(coordinator, connection)
	go functionExecutor(coordinator, connection)

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	writer(coordinator, ticker, interrupt, connection)
}

func setSession(connection *websocket.Conn, instructions string) {
	request := map[string]any{
		"type": "session.update",
		"session": map[string]any{
			"type":              "realtime",
			"tool_choice":       "auto",
			"output_modalities": []string{"text"},
			"instructions":      instructions,
		},
	}

	connection.WriteJSON(request)
}

func functionExecutor(coordinator Coordinator, connection *websocket.Conn) {
	for {
		executingFunction := <-coordinator.executingFunction
		funcName, callId := executingFunction.functionName, executingFunction.callId
		answer := registeredFunctions[funcName].Call(<-coordinator.params)[0].String()
		req := request{Type: "conversation.item.create", Item: &item{Type: "function_call_output", CallId: &callId, Output: &answer}}
		err := connection.WriteJSON(req)
		if err != nil {
			log.Println("write:", err)
			return
		}
	}
}

func reciever(coordinator Coordinator, connection *websocket.Conn) {
	defer close(coordinator.done)
	defer close(coordinator.executingFunction)
	for {
		_, rawMessage, err := connection.ReadMessage()
		var req request
		json.Unmarshal(rawMessage, &req)
		switch req.Type {
		case "session.updated":
		case "conversation.item.added":
		case "conversation.item.done":
			if (req.Item.Type == "message" && (*req.Item.Role) == "user") || req.Item.Type == "function_call_output" {
				connection.WriteJSON(request{Type: "response.create"})
			}
		case "response.created":
		case "response.done":
		case "response.output_item.added":
			i := *req.Item
			if i.Type == "function_call" {
				coordinator.executingFunction <- FunctionDescriptor{functionName: *i.Name, callId: *i.CallId}
			}
		case "response.output_text.delta":
			fmt.Print(*req.Delta)
		case "response.output_text.done":
			fmt.Println()
			fmt.Print("input text: ")
		case "response.content_part.added":
		case "response.content_part.done":
		case "response.output_item.done":
		case "response.function_call_arguments.done":
			var arguments map[string]any
			json.Unmarshal([]byte(*req.Arguments), &arguments)
			params := make([]reflect.Value, len(arguments))
			for key, val := range arguments {
				v, err := strconv.Atoi(key)
				if err != nil {
					fmt.Print("invalid parameter from server!")
				}
				params[v] = reflect.ValueOf(val)
			}
			coordinator.params <- params
		case "response.function_call_arguments.delta":
		default:

			if err != nil {
				log.Println("read:", err)
				return
			}
			log.Fatalf("unknown server message: %s", rawMessage)
		}
	}
}
