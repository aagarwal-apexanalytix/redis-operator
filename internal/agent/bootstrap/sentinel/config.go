package bootstrap

import (
	"fmt"
	"log"
	"net/netip"
	"strings"

	agentutil "github.com/OT-CONTAINER-KIT/redis-operator/internal/agent/util"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/consts"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/util"
	"github.com/Showmax/go-fqdn"
)

var fqdnHostname = fqdn.FqdnHostname

func announceHostname() (string, error) {
	name, err := fqdnHostname()
	if err != nil {
		return "", err
	}
	if !strings.Contains(name, ".") {
		return "", fmt.Errorf("hostname %q is not fully qualified", name)
	}
	return name, nil
}

func hasValidMasterAddress(raw string) bool {
	ip := strings.TrimSpace(raw)
	if ip == "" {
		return false
	}
	if addr, err := netip.ParseAddr(ip); err == nil && addr.Unmap().IsUnspecified() {
		return false
	}
	return true
}

// defaultSentinelConfig from https://github.com/OT-CONTAINER-KIT/redis/blob/master/sentinel.conf
const defaultSentinelConfig = `
daemonize no
pidfile /var/run/redis-sentinel.pid
logfile ""
dir /tmp

acllog-max-len 128

# sentinel monitor mymaster 127.0.0.1 6379 2
# sentinel down-after-milliseconds mymaster 30000
# sentinel parallel-syncs mymaster 1
# sentinel failover-timeout mymaster 180000
sentinel deny-scripts-reconfig yes
# SENTINEL resolve-hostnames no
# SENTINEL announce-hostnames no
# SENTINEL master-reboot-down-after-period mymaster 0
`

// GenerateConfig writes the Sentinel bootstrap configuration file from environment settings.
func GenerateConfig() error {
	confPath, _ := util.CoalesceEnv("SENTINEL_CONFIG_FILE", "/etc/redis/sentinel.conf")
	cfg := agentutil.NewConfig(confPath, defaultSentinelConfig)

	appendSentinelPasswordConfig(cfg)
	appendSentinelModeConfig(cfg)

	sentinelPort, _ := util.CoalesceEnv("SENTINEL_PORT", "26379")
	cfg.Append("port", sentinelPort)

	appendSentinelACLConfig(cfg)
	appendSentinelTLSConfig(cfg)

	externalConfigFile, _ := util.CoalesceEnv("EXTERNAL_CONFIG_FILE", "/etc/redis/external.conf.d/redis-sentinel-additional.conf")
	expandExternal, _ := util.CoalesceEnv(consts.ENV_KEY_EXPAND_EXTERNAL_CONFIG, "false")
	cfg.AppendExternalConfig(externalConfigFile, expandExternal == "true")

	if err := cfg.CommitRewritable(); err != nil {
		return err
	}

	fmt.Println("Starting sentinel service .....")
	return nil
}

func appendSentinelPasswordConfig(cfg *agentutil.Config) {
	if val, ok := util.CoalesceEnv("REDIS_PASSWORD", ""); ok {
		cfg.Append("masterauth", val)
		cfg.Append("requirepass", val)
		cfg.Append("protected-mode", "yes")
		return
	}
	fmt.Println("Sentinel is running without password which is not recommended")
	cfg.Append("protected-mode", "no")
}

func appendSentinelModeConfig(cfg *agentutil.Config) {
	masterGroupName, _ := util.CoalesceEnv("MASTER_GROUP_NAME", "mymaster")
	rawIP, _ := util.CoalesceEnv("IP", "")
	ip := strings.TrimSpace(rawIP)
	port, _ := util.CoalesceEnv("PORT", "6379")
	quorum, _ := util.CoalesceEnv("QUORUM", "2")
	downAfterMilliseconds, _ := util.CoalesceEnv("DOWN_AFTER_MILLISECONDS", "30000")
	parallelSyncs, _ := util.CoalesceEnv("PARALLEL_SYNCS", "1")
	failoverTimeout, _ := util.CoalesceEnv("FAILOVER_TIMEOUT", "180000")
	resolveHostnames, _ := util.CoalesceEnv("RESOLVE_HOSTNAMES", "no")
	announceHostnames, _ := util.CoalesceEnv("ANNOUNCE_HOSTNAMES", "no")

	if !hasValidMasterAddress(ip) {
		// FORK (fix #14): ask the peer sentinels for the master they follow before giving up, so a
		// sentinel restarted while its peers are healthy boots on the real master instead of
		// knowing none. When no peer can answer, bootstrapMonitorAddress returns the placeholder,
		// which hasValidMasterAddress rejects, and the monitor block is omitted as upstream does
		// (a3b4f75c): the per-master directives are FATAL without their monitor line, so they are
		// omitted with it. The sentinel readiness probe keeps such a sentinel unready until the
		// operator's SENTINEL MONITOR gives it the master.
		ip, port = bootstrapMonitorAddress(masterGroupName, port, resolveHostnames == "yes")
	}

	if hasValidMasterAddress(ip) {
		cfg.Append("sentinel monitor", masterGroupName, ip, port, quorum)
		cfg.Append("sentinel down-after-milliseconds", masterGroupName, downAfterMilliseconds)
		cfg.Append("sentinel parallel-syncs", masterGroupName, parallelSyncs)
		cfg.Append("sentinel failover-timeout", masterGroupName, failoverTimeout)
		if masterPassword, ok := util.CoalesceEnv("MASTER_PASSWORD", ""); ok {
			cfg.Append("sentinel auth-pass", masterGroupName, masterPassword)
		}
	}

	cfg.Append("sentinel resolve-hostnames", resolveHostnames)
	cfg.Append("sentinel announce-hostnames", announceHostnames)

	if sentinelID, ok := util.CoalesceEnv("SENTINEL_ID", ""); ok {
		cfg.Append("sentinel myid", sentinelID)
	}

	if announceHostnames == "yes" && resolveHostnames == "yes" {
		if fqdnName, err := announceHostname(); err != nil {
			log.Printf("Warning: Failed to get FQDN for sentinel announce-ip: %v", err)
		} else {
			cfg.Append("sentinel announce-ip", fqdnName)
		}
	}
}

func appendSentinelACLConfig(cfg *agentutil.Config) {
	aclMode, _ := util.CoalesceEnv("ACL_MODE", "")
	aclFilePath, _ := util.CoalesceEnv("ACL_FILE_PATH", "/etc/redis/user.acl")
	if aclMode == "true" {
		fmt.Println("ACL_MODE is true, modifying ACL file path to", aclFilePath)
		cfg.Append("aclfile", aclFilePath)
		return
	}
	fmt.Println("ACL_MODE is not true, skipping ACL file modification")
}

func appendSentinelTLSConfig(cfg *agentutil.Config) {
	if tlsMode, ok := util.CoalesceEnv("TLS_MODE", ""); !ok || tlsMode != "true" {
		fmt.Println("Running sentinel without TLS mode")
		return
	}
	redisTLSCert, _ := util.CoalesceEnv("REDIS_TLS_CERT", "")
	redisTLSCertKey, _ := util.CoalesceEnv("REDIS_TLS_CERT_KEY", "")
	redisTLSCACert, _ := util.CoalesceEnv("REDIS_TLS_CA_CERT", "")

	cfg.Append("port", "0")
	cfg.Append("tls-port", "26379")
	cfg.Append("tls-cert-file", redisTLSCert)
	cfg.Append("tls-key-file", redisTLSCertKey)
	if redisTLSCACert != "" {
		cfg.Append("tls-ca-cert-file", redisTLSCACert)
	}
	cfg.Append("tls-auth-clients", "optional")
	cfg.Append("tls-replication", "yes")
}

// bootstrapMonitorAddress picks the master for the `sentinel monitor` line when the IP env
// gives none. It asks the peer sentinels first, so a sentinel restarted while its peers are
// healthy boots on the master they already follow and never advertises the placeholder. When
// no peer can answer (the first sentinel of a new deployment, every sentinel restarted at
// once, TLS, or a lookup failure) it returns the placeholder, and the operator's next
// SENTINEL MONITOR sets the real master, as it always has.
func bootstrapMonitorAddress(masterGroupName, port string, allowHostname bool) (string, string) {
	if tlsMode, _ := util.CoalesceEnv("TLS_MODE", ""); tlsMode == "true" {
		// The init container that runs this bootstrap does not mount the TLS secret, so it
		// cannot open a TLS connection to a peer.
		log.Printf("Sentinel TLS is enabled: skipping the peer master lookup, writing placeholder master %s", placeholderMasterHost)
		return placeholderMasterHost, port
	}
	sentinelPort, _ := util.CoalesceEnv("SENTINEL_PORT", "26379")
	password, _ := util.CoalesceEnv("REDIS_PASSWORD", "")
	master, err := discoverPeerMaster(masterGroupName, sentinelPort, password, allowHostname)
	if err != nil {
		log.Printf("Warning: peer sentinels did not report a usable master (%v), writing placeholder master %s until the operator sets it", err, placeholderMasterHost)
		return placeholderMasterHost, port
	}
	log.Printf("Bootstrapping sentinel monitor from peer sentinels: master %s (config epoch %d)", master.address(), master.configEpoch)
	return master.host, master.port
}
