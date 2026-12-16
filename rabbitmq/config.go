package rabbitmq

import (
	"crypto/tls"
	"net"
	"net/url"
	"time"

	"github.com/smarty/messaging/v4"
	"github.com/smarty/messaging/v4/rabbitmq/adapter"
)

func New(options ...option) messaging.Connector {
	var config configuration
	Options.apply(options...)(&config)
	return newConnector(config)
}

type configuration struct {
	Address              *url.URL
	TLSConfig            *tls.Config
	MinimumTLSVersion    uint16
	Endpoint             brokerEndpoint
	TLSClient            tlsClientFunc
	Dialer               netDialer
	Connector            adapter.Connector
	Logger               logger
	Monitor              monitor
	Now                  func() time.Time
	TopologyFailurePanic bool
	Heartbeat            time.Duration
	BrokerTimeout        time.Duration
}

var Options singleton

type singleton struct{}
type option func(*configuration)

func (singleton) Address(value string) option {
	return func(this *configuration) { this.Address, _ = url.Parse(coalesce(value, defaultAddress)) }
}
func (singleton) BrokerAddress(value *url.URL) option {
	if value == nil {
		return Options.Address(defaultAddress)
	}

	return func(this *configuration) { this.Address = value }
}

// TLSConfig sets the TLS configuration for an amqps address; an amqp address
// stays plaintext and ignores it. A nil value is replaced with the default, so
// an amqps address never falls back to plaintext. The caller's configuration
// is copied, never altered.
func (singleton) TLSConfig(value *tls.Config) option {
	return func(this *configuration) { this.TLSConfig = value }
}

// MinimumTLSVersion sets the lowest TLS version an amqps connection may
// negotiate: tls.VersionTLS13 (the default) or tls.VersionTLS12, for brokers
// outside our fleet. Any other value is replaced with the default. It never
// lowers a higher MinVersion set in the TLS configuration, and it has no effect
// on a plaintext connection. A TLS configuration whose MaxVersion is below the
// minimum fails every handshake.
func (singleton) MinimumTLSVersion(value uint16) option {
	return func(this *configuration) { this.MinimumTLSVersion = sanitizeMinimumTLSVersion(value) }
}
func sanitizeMinimumTLSVersion(value uint16) uint16 {
	if value != tls.VersionTLS12 && value != tls.VersionTLS13 {
		return defaultMinimumTLSVersion
	}
	return value
}
func (singleton) Connector(value adapter.Connector) option {
	return func(this *configuration) { this.Connector = value }
}
func (singleton) Dialer(value netDialer) option {
	return func(this *configuration) { this.Dialer = value }
}
func (singleton) TLSClient(value tlsClientFunc) option {
	return func(this *configuration) { this.TLSClient = value }
}
func (singleton) PanicOnTopologyError(value bool) option {
	return func(this *configuration) { this.TopologyFailurePanic = value }
}
func (singleton) Logger(value logger) option {
	return func(this *configuration) { this.Logger = value }
}
func (singleton) Monitor(value monitor) option {
	return func(this *configuration) { this.Monitor = value }
}
func (singleton) Now(value func() time.Time) option {
	return func(this *configuration) { this.Now = value }
}

// Heartbeat sets the AMQP heartbeat interval the client requests. A value of
// 0 defers to the interval the broker offers (which disables the client-side
// dead-socket protection). The wire protocol carries whole seconds, so a
// positive value below one second rounds up to one second. This option
// replaces a negative value with the default.
func (singleton) Heartbeat(value time.Duration) option {
	return func(this *configuration) { this.Heartbeat = sanitizeHeartbeat(value) }
}
func sanitizeHeartbeat(value time.Duration) time.Duration {
	if value < 0 {
		return defaultHeartbeat
	}
	if value > 0 && value < time.Second {
		return time.Second
	}
	return value
}

// BrokerTimeout bounds every wait on the broker: a transaction commit or
// rollback, a publish, an acknowledgement, a channel close, a consumer cancel,
// and the connect handshake when the caller's context has no deadline. When the bound
// elapses, the library logs a warning, closes the connection the operation
// belongs to (which is what makes the pending call return), and returns the
// matching sentinel (ErrCommitTimeout, ErrPublishTimeout,
// ErrAcknowledgeTimeout, ErrCloseTimeout). Every channel on that connection
// is lost, so share a connection between a consumer and a transactional
// writer only if the consumer can tolerate a reconnect. A zero or negative
// value is replaced with the default, so the bound cannot be disabled by
// accident.
func (singleton) BrokerTimeout(value time.Duration) option {
	return func(this *configuration) { this.BrokerTimeout = sanitizeBrokerTimeout(value) }
}
func sanitizeBrokerTimeout(value time.Duration) time.Duration {
	if value <= 0 {
		return defaultBrokerTimeout
	}
	return value
}
func (singleton) apply(options ...option) option {
	return func(this *configuration) {
		for _, item := range Options.defaults(options...) {
			item(this)
		}

		if this.TLSConfig == nil {
			this.TLSConfig = defaultTLSConfig()
		}
		this.TLSConfig = this.TLSConfig.Clone() // never alter the caller's configuration
		this.TLSConfig.MinVersion = max(this.TLSConfig.MinVersion, this.MinimumTLSVersion)

		this.Endpoint = brokerEndpoint{Address: this.Address, TLSConfig: this.TLSConfig}

		if this.TLSClient == nil {
			this.TLSClient = func(conn net.Conn, config *tls.Config) tlsConn {
				return tls.Client(conn, config)
			}
		}

		if this.Dialer == nil {
			this.Dialer = &net.Dialer{}
		}

		this.Dialer = newTLSDialer(this.Dialer, *this)
	}
}
func (singleton) defaults(options ...option) []option {
	const defaultTopologyFailurePanic = true
	var defaultNow = time.Now
	var defaultLogger = nop{}
	var defaultMonitor = nop{}

	return append([]option{
		Options.Address(defaultAddress),
		Options.TLSConfig(defaultTLSConfig()),
		Options.MinimumTLSVersion(defaultMinimumTLSVersion),
		Options.Connector(adapter.New()),
		Options.PanicOnTopologyError(defaultTopologyFailurePanic),
		Options.Logger(defaultLogger),
		Options.Monitor(defaultMonitor),
		Options.Now(defaultNow),
		Options.Heartbeat(defaultHeartbeat),
		Options.BrokerTimeout(defaultBrokerTimeout),
	}, options...)
}

const (
	defaultAddress           = "amqp://guest:guest@127.0.0.1:5672/"
	defaultHeartbeat         = 10 * time.Second
	defaultBrokerTimeout     = 30 * time.Second
	defaultMinimumTLSVersion = tls.VersionTLS13
)

// defaultTLSConfig lists TLS 1.2 cipher suites only for a caller that lowers
// the minimum; Go does not allow TLS 1.3 cipher suites to be configured.
func defaultTLSConfig() *tls.Config {
	return &tls.Config{
		MinVersion:             defaultMinimumTLSVersion,
		SessionTicketsDisabled: true,
		CipherSuites: []uint16{
			tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
			tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
		},
	}
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

type nop struct{}

func (nop) Printf(_ string, _ ...any) {}

func (nop) ConnectionOpened(_ error)               {}
func (nop) ConnectionClosed()                      {}
func (nop) ConnectionBlocked(_ string)             {}
func (nop) ConnectionUnblocked()                   {}
func (nop) DispatchPublished()                     {}
func (nop) DeliveryReceived()                      {}
func (nop) DeliveryAcknowledged(_ uint16, _ error) {}
func (nop) TransactionCommitted(_ error)           {}
func (nop) TransactionRolledBack(_ error)          {}
