package rabbitmq

import (
	"crypto/tls"
	"testing"
	"time"

	"github.com/smarty/gunit"
	"github.com/smarty/gunit/assert/should"
)

func TestConfigFixture(t *testing.T) {
	gunit.Run(new(ConfigFixture), t)
}

type ConfigFixture struct {
	*gunit.Fixture
	config configuration
}

func (this *ConfigFixture) TestWhenCallingDefaultTLSConnector_UseStandardLibraryTLS() {
	Options.apply()(&this.config)
	conn := this.config.TLSClient(nil, nil)
	this.So(conn, should.HaveSameTypeAs, &tls.Conn{})
}

func (this *ConfigFixture) TestWhenBrokerTimeoutNotSpecified_UseDefault() {
	Options.apply()(&this.config)
	this.So(this.config.BrokerTimeout, should.Equal, 30*time.Second)
}
func (this *ConfigFixture) TestWhenBrokerTimeoutZero_UseDefault() {
	Options.apply(Options.BrokerTimeout(0))(&this.config)
	this.So(this.config.BrokerTimeout, should.Equal, defaultBrokerTimeout)
}
func (this *ConfigFixture) TestWhenBrokerTimeoutNegative_UseDefault() {
	Options.apply(Options.BrokerTimeout(-time.Second))(&this.config)
	this.So(this.config.BrokerTimeout, should.Equal, defaultBrokerTimeout)
}
func (this *ConfigFixture) TestWhenBrokerTimeoutPositive_KeepValue() {
	Options.apply(Options.BrokerTimeout(time.Minute))(&this.config)
	this.So(this.config.BrokerTimeout, should.Equal, time.Minute)
}

func (this *ConfigFixture) TestWhenTLSConfigNotSpecified_RequireTLS13() {
	Options.apply()(&this.config)
	this.So(this.config.TLSConfig.MinVersion, should.Equal, uint16(tls.VersionTLS13))
}
func (this *ConfigFixture) TestWhenTLSConfigNil_UseDefault() {
	Options.apply(Options.TLSConfig(nil))(&this.config)
	this.So(this.config.TLSConfig, should.NotBeNil)
	this.So(this.config.TLSConfig.MinVersion, should.Equal, uint16(tls.VersionTLS13))
}
func (this *ConfigFixture) TestWhenTLSConfigAllowsOlderVersions_RaiseToTLS13WithoutChangingTheCallerConfig() {
	for _, version := range []uint16{0, tls.VersionTLS10, tls.VersionTLS11, tls.VersionTLS12} {
		value := &tls.Config{MinVersion: version, ServerName: "broker"}
		Options.apply(Options.TLSConfig(value))(&this.config)
		this.So(this.config.TLSConfig.MinVersion, should.Equal, uint16(tls.VersionTLS13))
		this.So(this.config.TLSConfig.ServerName, should.Equal, "broker")
		this.So(value.MinVersion, should.Equal, version)
	}
}
func (this *ConfigFixture) TestWhenMinimumTLSVersionLoweredToTLS12_AllowTLS12() {
	Options.apply(Options.MinimumTLSVersion(tls.VersionTLS12), Options.TLSConfig(&tls.Config{}))(&this.config)
	this.So(this.config.TLSConfig.MinVersion, should.Equal, uint16(tls.VersionTLS12))
}
func (this *ConfigFixture) TestWhenMinimumTLSVersionLowered_KeepAHigherMinVersionFromTheTLSConfig() {
	Options.apply(Options.MinimumTLSVersion(tls.VersionTLS12), Options.TLSConfig(&tls.Config{MinVersion: tls.VersionTLS13}))(&this.config)
	this.So(this.config.TLSConfig.MinVersion, should.Equal, uint16(tls.VersionTLS13))
}
func (this *ConfigFixture) TestWhenMinimumTLSVersionUnsupported_UseDefault() {
	for _, version := range []uint16{0, tls.VersionTLS10, tls.VersionTLS11, 0xFFFF} {
		Options.apply(Options.MinimumTLSVersion(version))(&this.config)
		this.So(this.config.MinimumTLSVersion, should.Equal, uint16(tls.VersionTLS13))
		this.So(this.config.TLSConfig.MinVersion, should.Equal, uint16(tls.VersionTLS13))
	}
}
