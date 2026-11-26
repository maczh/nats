package nats

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/knadh/koanf"
	"github.com/knadh/koanf/parsers/yaml"
	"github.com/knadh/koanf/providers/rawbytes"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/sadlil/gologger"
)

type Nats struct {
	mu          sync.RWMutex
	configData  []byte
	conf        *koanf.Koanf
	multi       bool
	tags        []string
	connections map[string]*connection
}

type connection struct {
	Conn      *nats.Conn
	uri       string
	user      string
	password  string
	token     string
	nkeysSeed string
	nkeyfile  string
	jwtCreds  string
	Subs      map[string]*nats.Subscription
}

var NATS = &Nats{}
var logger = gologger.GetLogger()

func credentialPath(base, configured string) string {
	if strings.TrimSpace(configured) == "" {
		return ""
	}
	return filepath.Join(base, configured)
}

func (m *Nats) Init(configData []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	path, _ := filepath.Abs(filepath.Dir(os.Args[0]))
	m.configData = configData
	m.conf = koanf.New(".")
	if err := m.conf.Load(rawbytes.Provider(m.configData), yaml.Parser()); err != nil {
		logger.Error("load config failed, err: " + err.Error())
		return
	}
	if m.connections == nil || len(m.connections) == 0 {
		m.connections = make(map[string]*connection)
		m.tags = make([]string, 0)
		m.multi = m.conf.Bool("go.data.nats.multi")
		if m.multi {
			rawTags := strings.Split(m.conf.String("go.data.nats.conns"), ",")
			m.tags = make([]string, 0, len(rawTags))
			for _, rawTag := range rawTags {
				if tag := strings.TrimSpace(rawTag); tag != "" {
					m.tags = append(m.tags, tag)
				}
			}
			tags := m.tags
			for _, tag := range tags {
				conn := &connection{
					uri:       m.conf.String("go.data.nats." + tag + ".uri"),
					user:      m.conf.String("go.data.nats." + tag + ".user"),
					password:  m.conf.String("go.data.nats." + tag + ".password"),
					token:     m.conf.String("go.data.nats." + tag + ".token"),
					nkeysSeed: m.conf.String("go.data.nats." + tag + ".nkeys_seed"),
					jwtCreds:  credentialPath(path, m.conf.String("go.data.nats."+tag+".jwt_creds")),
				}
				options := getDefaultNatsOptions()
				if conn.user != "" && conn.password != "" {
					options = append(options, nats.UserInfo(conn.user, conn.password))
				} else if conn.token != "" {
					options = append(options, nats.Token(conn.token))
				} else if conn.nkeysSeed != "" {
					if conn.nkeyfile == "" {
						path, _ := filepath.Abs(filepath.Dir(os.Args[0]))
						nkeyfile := filepath.Join(path, "nats_nkey.uk")
						os.WriteFile(nkeyfile, []byte(conn.nkeysSeed), 0644)
						conn.nkeyfile = nkeyfile
					}
					opt, _ := nats.NkeyOptionFromSeed(conn.nkeyfile)
					options = append(options, opt)
				} else if conn.jwtCreds != "" {
					options = append(options, nats.UserCredentials(conn.jwtCreds))
				}

				c, err := nats.Connect(conn.uri, options...)
				if err != nil {
					logger.Error("connect Nats server failed, tag: " + tag + ", err: " + err.Error())
					continue
				}
				conn.Conn = c
				conn.Subs = make(map[string]*nats.Subscription)
				m.connections[tag] = conn
				logger.Info("connect Nats server success, tag: " + tag + ", server: " + conn.uri)
			}
		} else {
			conn := &connection{
				uri:       m.conf.String("go.data.nats.uri"),
				user:      m.conf.String("go.data.nats.user"),
				password:  m.conf.String("go.data.nats.password"),
				token:     m.conf.String("go.data.nats.token"),
				nkeysSeed: m.conf.String("go.data.nats.nkeys_seed"),
				jwtCreds:  credentialPath(path, m.conf.String("go.data.nats.jwt_creds")),
			}
			options := getDefaultNatsOptions()
			if conn.user != "" && conn.password != "" {
				options = append(options, nats.UserInfo(conn.user, conn.password))
			} else if conn.token != "" {
				options = append(options, nats.Token(conn.token))
			} else if conn.nkeysSeed != "" {
				if conn.nkeyfile == "" {
					path, _ := filepath.Abs(filepath.Dir(os.Args[0]))
					nkeyfile := filepath.Join(path, "nats_nkey.uk")
					os.WriteFile(nkeyfile, []byte(conn.nkeysSeed), 0644)
					conn.nkeyfile = nkeyfile
				}
				opt, _ := nats.NkeyOptionFromSeed(conn.nkeyfile)
				options = append(options, opt)
			} else if conn.jwtCreds != "" {
				options = append(options, nats.UserCredentials(conn.jwtCreds))
			}

			c, err := nats.Connect(conn.uri, options...)
			if err != nil {
				logger.Error("connect Nats server failed, err: " + err.Error())
				return
			}
			conn.Conn = c
			conn.Subs = make(map[string]*nats.Subscription)
			m.connections["0"] = conn
			logger.Info("connect Nats server success, server: " + conn.uri)
		}
	}
}

// func (c *connection) onConnectHandler(client paho.Client) {
// 	if len(c.Topics) > 0 {
// 		logger.Info("重新连接成功，重新订阅主题...")
// 		for _, topic := range c.Topics {
// 			token := c.Client.Subscribe(topic.Topic, topic.Qos, safeHandler(*topic.HandlerFunc))
// 			if token.Error() != nil {
// 				logger.Error("subscribe topic failed, topic: " + topic.Topic + ", err: " + token.Error().Error())
// 				return
// 			}
// 			token.Wait()
// 		}
// 	}
// }

func (m *Nats) GetConnection(tag ...string) (*connection, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.getConnectionLocked(tag...)
}

func (m *Nats) getConnectionLocked(tag ...string) (*connection, error) {
	if m.connections == nil {
		return nil, errors.New("nats is not initialized")
	}
	if !m.multi {
		conn := m.connections["0"]
		if conn == nil {
			return nil, errors.New("default connection is not configured")
		}
		if conn.Conn != nil && !conn.Conn.IsClosed() {
			return conn, nil
		} else {
			conn := m.connections["0"]
			opts := getDefaultNatsOptions()
			if conn.user != "" && conn.password != "" {
				opts = append(opts, nats.UserInfo(conn.user, conn.password))
			} else if conn.token != "" {
				opts = append(opts, nats.Token(conn.token))
			} else if conn.nkeysSeed != "" {
				if conn.nkeyfile == "" {
					path, _ := filepath.Abs(filepath.Dir(os.Args[0]))
					nkeyfile := filepath.Join(path, "nats_nkey.uk")
					os.WriteFile(nkeyfile, []byte(conn.nkeysSeed), 0644)
					conn.nkeyfile = nkeyfile
				}
				opt, _ := nats.NkeyOptionFromSeed(conn.nkeyfile)
				opts = append(opts, opt)
			} else if conn.jwtCreds != "" {
				opts = append(opts, nats.UserCredentials(conn.jwtCreds))
			}

			c, err := nats.Connect(conn.uri, opts...)
			if err != nil {
				logger.Error("reconnect Nats server failed, err: " + err.Error())
				return nil, err
			}
			conn.Conn = c
			m.connections["0"] = conn
			logger.Info("reconnect Nats server success, server: " + conn.uri)
			return conn, nil
		}
	}
	if len(tag) == 0 || tag[0] == "" {
		return nil, errors.New("tag is required for multi connections")
	}
	if _, ok := m.connections[tag[0]]; !ok {
		return nil, errors.New("connection not found for tag: " + tag[0])
	}
	conn := m.connections[tag[0]]
	if conn == nil {
		return nil, errors.New("connection is nil for tag: " + tag[0])
	}
	if conn.Conn != nil && !conn.Conn.IsClosed() {
		return conn, nil
	} else {
		opts := getDefaultNatsOptions()
		if conn.user != "" && conn.password != "" {
			opts = append(opts, nats.UserInfo(conn.user, conn.password))
		} else if conn.token != "" {
			opts = append(opts, nats.Token(conn.token))
		} else if conn.nkeysSeed != "" {
			if conn.nkeyfile == "" {
				path, _ := filepath.Abs(filepath.Dir(os.Args[0]))
				nkeyfile := filepath.Join(path, "nats_nkey.uk")
				os.WriteFile(nkeyfile, []byte(conn.nkeysSeed), 0644)
				conn.nkeyfile = nkeyfile
			}
			opt, _ := nats.NkeyOptionFromSeed(conn.nkeyfile)
			opts = append(opts, opt)
		} else if conn.jwtCreds != "" {
			opts = append(opts, nats.UserCredentials(conn.jwtCreds))
		}

		c, err := nats.Connect(conn.uri, opts...)
		if err != nil {
			logger.Error("reconnect Nats server failed, err: " + err.Error())
			return nil, err
		}
		conn.Conn = c
		m.connections[tag[0]] = conn
		return conn, nil
	}

}

func (m *Nats) Close() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.connections == nil {
		return
	}
	if !m.multi {
		conn := m.connections["0"]
		if conn == nil {
			return
		}
		if len(conn.Subs) > 0 {
			for _, topic := range conn.Subs {
				if topic != nil {
					_ = topic.Unsubscribe()
				}
			}
		}
		if conn.Conn != nil {
			conn.Conn.Close()
		}
		logger.Info("disconnect Nats server success, server: " + conn.uri)
		delete(m.connections, "0")
	} else {
		for tag, _ := range m.connections {
			if len(m.connections[tag].Subs) > 0 {
				for _, topic := range m.connections[tag].Subs {
					topic.Unsubscribe()
				}
			}
			if m.connections[tag].Conn != nil {
				m.connections[tag].Conn.Close()
			}
			logger.Info("disconnect Nats server success, tag: " + tag + ", server: " + m.connections[tag].uri)
			delete(m.connections, tag)
		}
	}
}

func (m *Nats) Check() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.connections == nil {
		return errors.New("nats is not initialized")
	}
	var err error
	if m.multi {
		for tag, conn := range m.connections {
			if conn == nil {
				return errors.New("nil nats connection")
			}
			if conn.Conn == nil || conn.Conn.IsClosed() {
				logger.Error("Nats client not connected, tag: " + tag)
				opts := getDefaultNatsOptions()
				if conn.user != "" && conn.password != "" {
					opts = append(opts, nats.UserInfo(conn.user, conn.password))
				} else if conn.token != "" {
					opts = append(opts, nats.Token(conn.token))
				} else if conn.nkeysSeed != "" {
					if conn.nkeyfile == "" {
						path, _ := filepath.Abs(filepath.Dir(os.Args[0]))
						nkeyfile := filepath.Join(path, "nats_nkey.uk")
						os.WriteFile(nkeyfile, []byte(conn.nkeysSeed), 0644)
						conn.nkeyfile = nkeyfile
					}
					opt, _ := nats.NkeyOptionFromSeed(conn.nkeyfile)
					opts = append(opts, opt)
				} else if conn.jwtCreds != "" {
					opts = append(opts, nats.UserCredentials(conn.jwtCreds))
				}

				c, err := nats.Connect(conn.uri, opts...)
				if err != nil {
					logger.Error("reconnect Nats server failed, err: " + err.Error())
					return err
				}
				conn.Conn = c
				m.connections[tag] = conn
			}
		}
	} else {
		conn := m.connections["0"]
		if conn == nil {
			return errors.New("default connection is not configured")
		}
		if conn.Conn == nil || conn.Conn.IsClosed() {
			logger.Error("Nats client not connected")
			opts := getDefaultNatsOptions()
			if conn.user != "" && conn.password != "" {
				opts = append(opts, nats.UserInfo(conn.user, conn.password))
			} else if conn.token != "" {
				opts = append(opts, nats.Token(conn.token))
			} else if conn.nkeysSeed != "" {
				if conn.nkeyfile == "" {
					path, _ := filepath.Abs(filepath.Dir(os.Args[0]))
					nkeyfile := filepath.Join(path, "nats_nkey.uk")
					os.WriteFile(nkeyfile, []byte(conn.nkeysSeed), 0644)
					conn.nkeyfile = nkeyfile
				}
				opt, _ := nats.NkeyOptionFromSeed(conn.nkeyfile)
				opts = append(opts, opt)
			} else if conn.jwtCreds != "" {
				opts = append(opts, nats.UserCredentials(conn.jwtCreds))
			}

			c, err := nats.Connect(conn.uri, opts...)
			if err != nil {
				logger.Error("reconnect Nats server failed, err: " + err.Error())
				return err
			}
			conn.Conn = c
			m.connections["0"] = conn
		}
	}
	return err
}

// safeHandler 包装MessageHandler，捕获panic
func safeHandler(handler nats.MsgHandler) nats.MsgHandler {
	return func(msg *nats.Msg) {
		defer func() {
			if r := recover(); r != nil {
				subject := "<nil>"
				if msg != nil {
					subject = msg.Subject
				}
				logger.Error("Nats message handler panic: " + subject + ", error: " + fmt.Sprintf("%v", r))
			}
		}()
		if handler == nil {
			return
		}
		handler(msg)
	}
}

func (m *Nats) Subscribe(tag, topic string, handlerFunc nats.MsgHandler) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	conn, err := m.getConnectionLocked(tag)
	if err != nil {
		return err
	}
	// 使用安全包装的handler
	subs, err := conn.Conn.Subscribe(topic, safeHandler(handlerFunc))
	if err != nil {
		logger.Error("subscribe topic failed, topic: " + topic + ", err: " + err.Error())
		return err
	}
	if tag == "" {
		tag = "0"
	}
	if conn.Subs == nil {
		conn.Subs = make(map[string]*nats.Subscription)
	}
	conn.Subs[topic] = subs
	return nil
}

func (m *Nats) Publish(tag, topic string, payload []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	conn, err := m.getConnectionLocked(tag)
	if err != nil {
		return err
	}
	if conn == nil || conn.Conn == nil || conn.Conn.IsClosed() {
		return errors.New("nats connection is unavailable")
	}
	if err := conn.Conn.Publish(topic, payload); err != nil {
		logger.Error("publish topic failed, topic: " + topic + ", err: " + err.Error())
		return err
	}
	return nil
}

func (m *Nats) SubscribeQueue(tag, topic, queueName string, handlerFunc nats.MsgHandler) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	conn, err := m.getConnectionLocked(tag)
	if err != nil {
		return err
	}
	// 使用安全包装的handler
	subs, err := conn.Conn.QueueSubscribe(topic, queueName, safeHandler(handlerFunc))
	if err != nil {
		logger.Error("subscribe topic failed, topic: " + topic + ", queueName: " + queueName + ", err: " + err.Error())
		return err
	}
	if tag == "" {
		tag = "0"
	}
	if conn.Subs == nil {
		conn.Subs = make(map[string]*nats.Subscription)
	}
	conn.Subs[fmt.Sprintf("%s_%s", topic, queueName)] = subs
	return nil
}

func (m *Nats) CreateStream(tag, streamName string, subjects []string) (*jetstream.Stream, error) {
	conn, err := m.GetConnection(tag)
	if err != nil {
		return nil, err
	}
	js, err := jetstream.New(conn.Conn)
	if err != nil {
		logger.Error("create jetstream failed, err: " + err.Error())
		return nil, err
	}
	stream, err := js.CreateStream(context.Background(), jetstream.StreamConfig{
		Name:     streamName,
		Subjects: subjects,
		Storage:  jetstream.FileStorage,
	})
	if err != nil {
		logger.Error("create stream failed, err: " + err.Error())
		return nil, err
	}
	return &stream, nil
}

func (m *Nats) GetStream(tag, streamName string) (*jetstream.Stream, error) {
	conn, err := m.GetConnection(tag)
	if err != nil {
		return nil, err
	}
	js, err := jetstream.New(conn.Conn)
	if err != nil {
		logger.Error("create jetstream failed, err: " + err.Error())
		return nil, err
	}
	stream, err := js.Stream(context.Background(), streamName)
	if err != nil {
		logger.Error("get stream failed, err: " + err.Error())
		return nil, err
	}
	return &stream, nil
}

func (m *Nats) DeleteStream(tag, streamName string) error {
	conn, err := m.GetConnection(tag)
	if err != nil {
		return err
	}
	js, err := jetstream.New(conn.Conn)
	if err != nil {
		logger.Error("create jetstream failed, err: " + err.Error())
		return err
	}
	err = js.DeleteStream(context.Background(), streamName)
	if err != nil {
		logger.Error("delete stream failed, err: " + err.Error())
		return err
	}
	return nil
}

func (m *Nats) PublishStream(tag, streamName string, data []byte, subject string) (*jetstream.PubAck, error) {
	conn, err := m.GetConnection(tag)
	if err != nil {
		return nil, err
	}
	js, err := jetstream.New(conn.Conn)
	if err != nil {
		logger.Error("create jetstream failed, err: " + err.Error())
		return nil, err
	}
	var pubAck *jetstream.PubAck
	if subject != "" {
		pubAck, err = js.Publish(context.Background(), subject, data)
	} else {
		pubAck, err = js.Publish(context.Background(), streamName, data)
	}
	if err != nil {
		logger.Error("publish message to jetstream failed, err: " + err.Error())
		return nil, err
	}
	return pubAck, nil
}

func (m *Nats) SubscribeStream(tag, streamName, consumerName string, handlerFunc jetstream.MessageHandler) error {
	conn, err := m.GetConnection(tag)
	if err != nil {
		return err
	}
	js, err := jetstream.New(conn.Conn)
	if err != nil {
		logger.Error("create jetstream failed, err: " + err.Error())
		return err
	}
	var cons jetstream.Consumer
	if consumerName != "" {
		cons, err = js.Consumer(context.Background(), streamName, consumerName)
		if err != nil {
			// 如果消费者不存在，则创建它
			cons, err = js.CreateConsumer(context.Background(), streamName, jetstream.ConsumerConfig{
				Durable:           consumerName,
				DeliverPolicy:     jetstream.DeliverAllPolicy,
				FilterSubject:     streamName,
				InactiveThreshold: time.Hour,
			})
			if err != nil {
				logger.Error("create consumer failed, err: " + err.Error())
				return err
			}
		}
	} else {
		// 创建临时消费者
		cons, err = js.CreateConsumer(context.Background(), streamName, jetstream.ConsumerConfig{
			DeliverPolicy:     jetstream.DeliverAllPolicy,
			FilterSubject:     streamName,
			InactiveThreshold: time.Hour,
		})
		if err != nil {
			logger.Error("create temporary consumer failed, err: " + err.Error())
			return err
		}
	}

	// 使用安全包装的handler
	safeHandler := func(msg jetstream.Msg) {
		defer func() {
			if r := recover(); r != nil {
				logger.Error("JetStream message handler panic: " + msg.Subject() + ", error: " + fmt.Sprintf("%v", r))
			}
		}()
		if handlerFunc == nil {
			return
		}
		handlerFunc(msg)
	}

	_, err = cons.Consume(safeHandler)
	if err != nil {
		logger.Error("subscribe stream failed, err: " + err.Error())
		return err
	}

	// 将订阅保存到连接中以便后续管理
	if tag == "" {
		tag = "0"
	}
	// subjectKey := fmt.Sprintf("js_%s_%s", streamName, consumerName)
	// conn.Subs[subjectKey] = sub

	return nil
}

func (m *Nats) CreateOrUpdateConsumer(tag, streamName, consumerName string, cfg *jetstream.ConsumerConfig) (*jetstream.Consumer, error) {
	conn, err := m.GetConnection(tag)
	if err != nil {
		return nil, err
	}
	js, err := jetstream.New(conn.Conn)
	if err != nil {
		logger.Error("create jetstream failed, err: " + err.Error())
		return nil, err
	}

	consumer, err := js.CreateOrUpdateConsumer(context.Background(), streamName, *cfg)
	if err != nil {
		logger.Error("create or update consumer failed, err: " + err.Error())
		return nil, err
	}

	return &consumer, nil
}

func (m *Nats) GetConsumer(tag, streamName, consumerName string) (jetstream.Consumer, error) {
	conn, err := m.GetConnection(tag)
	if err != nil {
		return nil, err
	}
	js, err := jetstream.New(conn.Conn)
	if err != nil {
		logger.Error("create jetstream failed, err: " + err.Error())
		return nil, err
	}

	consumer, err := js.Consumer(context.Background(), streamName, consumerName)
	if err != nil {
		logger.Error("get consumer failed, err: " + err.Error())
		return nil, err
	}

	return consumer, nil
}

func (m *Nats) DeleteConsumer(tag, streamName, consumerName string) error {
	conn, err := m.GetConnection(tag)
	if err != nil {
		return err
	}
	js, err := jetstream.New(conn.Conn)
	if err != nil {
		logger.Error("create jetstream failed, err: " + err.Error())
		return err
	}

	err = js.DeleteConsumer(context.Background(), streamName, consumerName)
	if err != nil {
		logger.Error("delete consumer failed, err: " + err.Error())
		return err
	}

	return nil
}

func (m *Nats) UnSubscribe(tag string, topics ...string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	conn, err := m.getConnectionLocked(tag)
	if err != nil {
		return err
	}
	if tag == "" && !m.multi {
		tag = "0"
	}
	if conn.Subs == nil {
		return nil
	}
	for _, topic := range topics {
		sub := conn.Subs[topic]
		if sub == nil {
			continue
		}
		if err := sub.Unsubscribe(); err != nil {
			return err
		}
		delete(conn.Subs, topic)
	}
	return nil
}

func getDefaultNatsOptions() []nats.Option {
	return []nats.Option{
		nats.RetryOnFailedConnect(true),
		nats.MaxReconnects(100),
		nats.ReconnectWait(time.Second),
	}
}
