package main

import (
	"bufio"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"
)

// MsgKind distinguishes between regular messages and system notifications.
type MsgKind int

const (
	KindChat MsgKind = iota
	KindJoin
	KindLeave
)

// Packet models a routed message containing payload, sender metadata, and a timestamp.
type Packet struct {
	Kind      MsgKind
	Sender    string
	Content   string
	Timestamp time.Time
}

// Format formats the packet into a user-friendly terminal output string.
func (p Packet) Format() string {
	timeStr := p.Timestamp.Format("15:04:05")
	switch p.Kind {
	case KindJoin:
		return fmt.Sprintf("[%s] 🟢 Notification: %s", timeStr, p.Content)
	case KindLeave:
		return fmt.Sprintf("[%s] 🔴 Notification: %s", timeStr, p.Content)
	default:
		return fmt.Sprintf("[%s] <%s>: %s", timeStr, p.Sender, p.Content)
	}
}

// UserSession encapsulates an active participant's state and communication channel.
type UserSession struct {
	Username string
	Inbox    chan Packet
	closeCh  chan struct{}
	once     sync.Once
}

// NewUserSession creates an active session with a dedicated inbox buffer.
func NewUserSession(username string) *UserSession {
	return &UserSession{
		Username: username,
		Inbox:    make(chan Packet, 64),
		closeCh:  make(chan struct{}),
	}
}

// Terminate closes the session's internal channel safely.
func (u *UserSession) Terminate() {
	u.once.Do(func() {
		close(u.closeCh)
	})
}

// MessageBroker manages all participant sessions and coordinates concurrency via channels.
type MessageBroker struct {
	RegisterCh   chan *UserSession // Channel for onboarding new participants
	UnregisterCh chan string       // Channel for offboarding departures
	BroadcastCh  chan Packet       // Channel for distributing messages
	shutdownCh   chan struct{}

	sessions map[string]*UserSession
	mu       sync.RWMutex
	wg       sync.WaitGroup
	stopOnce sync.Once
}

// NewMessageBroker initializes a fresh message broker instance.
func NewMessageBroker() *MessageBroker {
	return &MessageBroker{
		RegisterCh:   make(chan *UserSession, 16),
		UnregisterCh: make(chan string, 16),
		BroadcastCh:  make(chan Packet, 128),
		shutdownCh:   make(chan struct{}),
		sessions:     make(map[string]*UserSession),
	}
}

// Start launches the central event-handling loop in a dedicated goroutine.
func (b *MessageBroker) Start() {
	b.wg.Add(1)
	go func() {
		defer b.wg.Done()
		for {
			select {
			// Register Pipe: Handle newly joined participant
			case session := <-b.RegisterCh:
				b.mu.Lock()
				b.sessions[session.Username] = session
				b.dispatchBroadcast(Packet{
					Kind:      KindJoin,
					Sender:    session.Username,
					Content:   fmt.Sprintf("'%s' has entered the conversation.", session.Username),
					Timestamp: time.Now(),
				})
				b.mu.Unlock()

			// Unregister Pipe: Handle participant disconnection
			case name := <-b.UnregisterCh:
				b.mu.Lock()
				if session, ok := b.sessions[name]; ok {
					session.Terminate()
					delete(b.sessions, name)
					b.dispatchBroadcast(Packet{
						Kind:      KindLeave,
						Sender:    name,
						Content:   fmt.Sprintf("'%s' has left the conversation.", name),
						Timestamp: time.Now(),
					})
				}
				b.mu.Unlock()

			// Broadcast Pipe: Distribute regular message to all active participants
			case packet := <-b.BroadcastCh:
				b.mu.Lock()
				b.dispatchBroadcast(packet)
				b.mu.Unlock()

			// Termination signal: Cleanly close all active client sessions
			case <-b.shutdownCh:
				b.mu.Lock()
				for username, session := range b.sessions {
					session.Terminate()
					delete(b.sessions, username)
				}
				b.mu.Unlock()
				return
			}
		}
	}()
}

// dispatchBroadcast delivers a packet to all peers (excluding the original sender).
func (b *MessageBroker) dispatchBroadcast(pkt Packet) {
	for _, session := range b.sessions {
		if session.Username == pkt.Sender {
			continue
		}
		select {
		case session.Inbox <- pkt:
		default:
			// Avoid blocking the broker if an inbox buffer is full
		}
	}
}

// RunUserWorker spawns a background listener for the user's incoming packet stream.
func (b *MessageBroker) RunUserWorker(session *UserSession) {
	b.wg.Add(1)
	go func() {
		defer b.wg.Done()
		for {
			select {
			case pkt, ok := <-session.Inbox:
				if !ok {
					return
				}
				fmt.Printf("\n[Inbox -> %s] %s\n", session.Username, pkt.Format())
			case <-session.closeCh:
				return
			}
		}
	}()
}

// Shutdown initiates a graceful termination of the broker and all child workers.
func (b *MessageBroker) Shutdown() {
	b.stopOnce.Do(func() {
		close(b.shutdownCh)
	})
	b.wg.Wait()
	fmt.Println("\nMessage broker shut down successfully. All routines exited.")
}

func main() {
	broker := NewMessageBroker()
	broker.Start()

	// Capture interrupt signals for graceful teardown
	interruptCh := make(chan os.Signal, 1)
	signal.Notify(interruptCh, os.Interrupt, syscall.SIGTERM)

	exitApp := make(chan struct{})
	go func() {
		select {
		case <-interruptCh:
			broker.Shutdown()
			os.Exit(0)
		case <-exitApp:
		}
	}()

	scanner := bufio.NewScanner(os.Stdin)
	var currentActiveUser string

	displayHelp()

	for {
		if currentActiveUser == "" {
			fmt.Print("chat> ")
		} else {
			fmt.Printf("chat [%s]> ", currentActiveUser)
		}

		if !scanner.Scan() {
			break
		}
		rawInput := strings.TrimSpace(scanner.Text())
		if rawInput == "" {
			continue
		}

		tokens := strings.SplitN(rawInput, " ", 2)
		cmd := strings.ToLower(tokens[0])
		arg := ""
		if len(tokens) > 1 {
			arg = strings.TrimSpace(tokens[1])
		}

		switch cmd {
		case "/join", "/create", "1":
			if arg == "" {
				fmt.Print("Enter username: ")
				if scanner.Scan() {
					arg = strings.TrimSpace(scanner.Text())
				}
			}
			if arg == "" {
				fmt.Println("Error: Username cannot be blank.")
				continue
			}

			broker.mu.Lock()
			if _, exists := broker.sessions[arg]; exists {
				broker.mu.Unlock()
				fmt.Printf("Error: Username '%s' is already registered.\n", arg)
			} else {
				session := NewUserSession(arg)
				broker.RunUserWorker(session)
				broker.RegisterCh <- session
				broker.mu.Unlock()

				fmt.Printf("Successfully joined as '%s'.\n", arg)
				if currentActiveUser == "" {
					currentActiveUser = arg
					fmt.Printf("Active focus set to '%s'.\n", currentActiveUser)
				}
			}

		case "/list", "/who", "2":
			broker.mu.RLock()
			fmt.Println("\n=== Active Participants ===")
			if len(broker.sessions) == 0 {
				fmt.Println("(No participants connected)")
			} else {
				for name := range broker.sessions {
					marker := ""
					if name == currentActiveUser {
						marker = " [Active Context]"
					}
					fmt.Printf(" • %s%s\n", name, marker)
				}
			}
			fmt.Println("===========================")
			broker.mu.RUnlock()

		case "/switch", "/focus", "3":
			if arg == "" {
				fmt.Print("Enter username to switch to: ")
				if scanner.Scan() {
					arg = strings.TrimSpace(scanner.Text())
				}
			}
			if arg == "" {
				fmt.Println("Error: Username cannot be blank.")
				continue
			}

			broker.mu.RLock()
			_, exists := broker.sessions[arg]
			broker.mu.RUnlock()

			if !exists {
				fmt.Printf("Error: No active user named '%s'.\n", arg)
			} else {
				currentActiveUser = arg
				fmt.Printf("Switched active user to: %s\n", currentActiveUser)
			}

		case "/send", "/say", "4":
			if currentActiveUser == "" {
				fmt.Println("Error: No user currently selected. Use /switch or /join first.")
				continue
			}
			if arg == "" {
				fmt.Print("Enter message: ")
				if scanner.Scan() {
					arg = strings.TrimSpace(scanner.Text())
				}
			}
			if arg == "" {
				fmt.Println("Error: Message body cannot be empty.")
				continue
			}

			broker.BroadcastCh <- Packet{
				Kind:      KindChat,
				Sender:    currentActiveUser,
				Content:   arg,
				Timestamp: time.Now(),
			}
			fmt.Println("Message dispatched.")

		case "/leave", "/remove", "5":
			if arg == "" {
				fmt.Print("Enter username to disconnect: ")
				if scanner.Scan() {
					arg = strings.TrimSpace(scanner.Text())
				}
			}
			if arg == "" {
				fmt.Println("Error: Username cannot be blank.")
				continue
			}

			broker.mu.RLock()
			_, exists := broker.sessions[arg]
			broker.mu.RUnlock()

			if !exists {
				fmt.Printf("Error: User '%s' is not registered.\n", arg)
			} else {
				broker.UnregisterCh <- arg
				fmt.Printf("Removed '%s' from the session.\n", arg)
				if currentActiveUser == arg {
					currentActiveUser = ""
					fmt.Println("Active user was removed. Use /switch to select another user.")
				}
			}

		case "/help", "/h", "menu", "6":
			displayHelp()

		case "/quit", "/exit", "7":
			close(exitApp)
			broker.Shutdown()
			return

		default:
			// If text is entered without command prefix and a user is active, broadcast directly
			if currentActiveUser != "" {
				broker.BroadcastCh <- Packet{
					Kind:      KindChat,
					Sender:    currentActiveUser,
					Content:   rawInput,
					Timestamp: time.Now(),
				}
				fmt.Println("Message dispatched.")
			} else {
				fmt.Println("Unknown command. Type /help to view available commands.")
			}
		}
	}
}

func displayHelp() {
	fmt.Println("\n==========================================")
	fmt.Println("   Distributed Chat Broker (Go Channels)  ")
	fmt.Println("==========================================")
	fmt.Println(" Options:")
	fmt.Println(" 1. /join <username>    - Register & connect a new user")
	fmt.Println(" 2. /list               - Display all active participants")
	fmt.Println(" 3. /switch <username>  - Switch the current terminal focus")
	fmt.Println(" 4. /send <message>     - Broadcast message as active user")
	fmt.Println(" 5. /leave <username>   - Disconnect a participant")
	fmt.Println(" 6. /help               - Show this help menu")
	fmt.Println(" 7. /quit               - Stop broker & exit")
	fmt.Println("==========================================")
}
