package rabbitmq

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/smarty/gunit"
	"github.com/smarty/gunit/assert/should"
)

func TestDialerFixture(t *testing.T) {
	gunit.Run(new(DialerFixture), t)
}

type DialerFixture struct {
	*gunit.Fixture

	backgroundContext context.Context
	dialer            netDialer
	brokerAddress     string
	tlsConfig         *tls.Config

	dialedContext  context.Context
	dialedNetwork  string
	dialedAddress  string
	dialConnection net.Conn
	dialError      error

	dialedTLSConn    net.Conn
	dialedTLSConfig  *tls.Config
	handshakeError   error
	handshakeBlocks  bool
	callsToHandshake int
	callsToClose     int
}

func (this *DialerFixture) Setup() {
	this.backgroundContext = context.Background()
	this.brokerAddress = "amqps://localhost:5672/"
	this.tlsConfig = &tls.Config{}
	this.dialConnection = this
	this.initializeTLSDialer()
}
func (this *DialerFixture) initializeTLSDialer() {
	config := configuration{}
	Options.apply(
		Options.Address(this.brokerAddress),
		Options.TLSConfig(this.tlsConfig),
		Options.TLSClient(this.tlsClient),
		Options.BrokerTimeout(time.Millisecond*5),
	)(&config)
	this.dialer = newTLSDialer(this, config)
}

func (this *DialerFixture) TestWhenDialingFails_ReturnUnderlyingError() {
	this.dialError = errors.New("")
	this.dialConnection = nil

	conn, err := this.dialer.DialContext(this.backgroundContext, "network", "address")

	this.So(conn, should.BeNil)
	this.So(err, should.Equal, this.dialError)
	_, bounded := this.dialedContext.Deadline()
	this.So(bounded, should.BeTrue) // the dial and handshake are bounded when the caller sets no deadline
	this.So(this.dialedNetwork, should.Equal, "network")
	this.So(this.dialedAddress, should.Equal, "address")
	this.So(this.callsToHandshake, should.Equal, 0)
}

func (this *DialerFixture) TestWhenNilTLSConfigSpecified_EstablishTLSConnectionWithTheDefault() {
	this.tlsConfig = nil
	this.initializeTLSDialer()

	conn, err := this.dialer.DialContext(this.backgroundContext, "network", "address")

	this.So(conn, should.Equal, this)
	this.So(err, should.BeNil)
	this.So(this.callsToHandshake, should.Equal, 1) // amqps never falls back to plaintext
	this.So(this.dialedTLSConfig.MinVersion, should.Equal, uint16(tls.VersionTLS13))
}

func (this *DialerFixture) TestWhenAddressSchemaDoesNotSpecifyAMQPS_DoNotEstablishTLSConnection() {
	this.brokerAddress = "amqp://localhost:5672"
	this.initializeTLSDialer()

	conn, err := this.dialer.DialContext(this.backgroundContext, "network", "address")

	this.So(conn, should.Equal, this)
	this.So(err, should.BeNil)
	this.So(this.callsToHandshake, should.Equal, 0)
}

func (this *DialerFixture) TestWhenNoServerNameSpecified_UseServerNameFromBrokerAddress() {
	_, _ = this.dialer.DialContext(this.backgroundContext, "network", "address")

	this.So(this.dialedTLSConfig.ServerName, should.Equal, "localhost")
}

func (this *DialerFixture) TestWhenEstablishingTLSConnection_ReturnTLSConnection() {
	conn, err := this.dialer.DialContext(this.backgroundContext, "network", "address")

	this.So(conn, should.Equal, this)
	this.So(err, should.BeNil)
	this.So(this.callsToHandshake, should.Equal, 1)
	this.So(this.dialedTLSConn, should.Equal, this)
	this.So(this.dialedTLSConfig.MinVersion, should.Equal, uint16(tls.VersionTLS13))
}

func (this *DialerFixture) TestWhenHandshakeBlocks_HonorTheCallerDeadlineAndCloseTheConnection() {
	this.handshakeBlocks = true
	ctx, cancel := context.WithTimeout(this.backgroundContext, time.Millisecond*5)
	defer cancel()

	conn, err := this.dialer.DialContext(ctx, "network", "address")

	this.So(conn, should.BeNil)
	this.So(err, should.Equal, context.DeadlineExceeded)
	this.So(this.callsToClose, should.Equal, 1)
}
func (this *DialerFixture) TestWhenHandshakeBlocksWithoutACallerDeadline_BoundItWithTheConfiguredTimeout() {
	this.handshakeBlocks = true

	conn, err := this.dialer.DialContext(this.backgroundContext, "network", "address")

	this.So(conn, should.BeNil)
	this.So(err, should.Equal, context.DeadlineExceeded)
	this.So(this.callsToClose, should.Equal, 1)
}
func (this *DialerFixture) TestWhenHandshakeFails_CloseConnectionAndReturnError() {
	this.handshakeError = errors.New("")
	conn, err := this.dialer.DialContext(this.backgroundContext, "network", "address")

	this.So(conn, should.BeNil)
	this.So(err, should.Equal, this.handshakeError)
	this.So(this.callsToHandshake, should.Equal, 1)
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

func (this *DialerFixture) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	this.dialedContext = ctx
	this.dialedNetwork = network
	this.dialedAddress = address
	return this.dialConnection, this.dialError
}

func (this *DialerFixture) tlsClient(conn net.Conn, config *tls.Config) tlsConn {
	this.dialedTLSConn = conn
	this.dialedTLSConfig = config
	return this
}

////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////

func (this *DialerFixture) HandshakeContext(ctx context.Context) error {
	this.callsToHandshake++
	if this.handshakeBlocks {
		<-ctx.Done()
		return ctx.Err()
	}
	return this.handshakeError
}
func (this *DialerFixture) Read(b []byte) (n int, err error)   { panic("nop") }
func (this *DialerFixture) Close() error                       { this.callsToClose++; return nil }
func (this *DialerFixture) LocalAddr() net.Addr                { panic("nop") }
func (this *DialerFixture) RemoteAddr() net.Addr               { panic("nop") }
func (this *DialerFixture) SetDeadline(t time.Time) error      { panic("nop") }
func (this *DialerFixture) SetReadDeadline(t time.Time) error  { panic("nop") }
func (this *DialerFixture) SetWriteDeadline(t time.Time) error { panic("nop") }
