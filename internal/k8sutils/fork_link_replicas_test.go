package k8sutils

import (
	"context"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
)

// FORK: one replica that does not answer must not leave the next one a master.
func TestCreateMasterSlaveReplicationGoesOnAfterAnError(t *testing.T) {
	cr, k8s, mocks, makeClient := newReplicationFixture(t, "valkey-0", "valkey-1", "valkey-2")
	mocks["valkey-0"].ExpectSlaveOf("NO", "ONE").SetVal("OK")
	mocks["valkey-1"].ExpectInfo("Replication").SetErr(redis.ErrClosed)
	mocks["valkey-1"].ExpectSlaveOf(masterFQDN, "6379").SetErr(redis.ErrClosed)
	mocks["valkey-2"].ExpectInfo("Replication").SetVal(replicaAttachedTo("10.244.3.17"))
	mocks["valkey-2"].ExpectSlaveOf(masterFQDN, "6379").SetVal("OK")

	err := createMasterSlaveReplication(context.TODO(), k8s, cr, []string{"valkey-0", "valkey-1", "valkey-2"}, "valkey-0", true, makeClient)

	assert.ErrorContains(t, err, "valkey-1")
	assert.NoError(t, mocks["valkey-2"].ExpectationsWereMet())
}
