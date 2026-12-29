// Copyright 2026 Dolthub, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package embedded

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestConnTxAfterConnectContextCanceled verifies that canceling the context
// used to open a connection does not break subsequent Commit, Rollback, or
// Begin calls on that connection, while preserving values from that context.
func TestConnTxAfterConnectContextCanceled(t *testing.T) {
	type ctxKey struct{}

	connector, err := NewConnector(Config{
		Directory:   t.TempDir(),
		CommitName:  "test",
		CommitEmail: "test@example.com",
	})
	require.NoError(t, err)
	db := sql.OpenDB(connector)
	t.Cleanup(func() {
		require.NoError(t, db.Close())
		require.NoError(t, connector.Close())
	})

	reqCtx, cancel := context.WithCancel(context.WithValue(t.Context(), ctxKey{}, "preserved"))
	conn, err := db.Conn(reqCtx)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, conn.Close())
	})

	for _, q := range []string{
		"CREATE DATABASE test",
		"USE test",
		"CREATE TABLE t (pk INT PRIMARY KEY)",
	} {
		_, err := conn.ExecContext(reqCtx, q)
		require.NoError(t, err)
	}

	cancel()

	require.NoError(t, conn.Raw(func(raw any) error {
		d := raw.(*DoltConn)
		require.NoError(t, d.gmsCtx.Err())
		require.Equal(t, "preserved", d.gmsCtx.Value(ctxKey{}))
		return nil
	}))

	ctx := t.Context()

	_, err = conn.ExecContext(ctx, "INSERT INTO t VALUES (1)")
	require.NoError(t, err)

	tx, err := conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, "INSERT INTO t VALUES (2)")
	require.NoError(t, err)
	require.NoError(t, tx.Commit())

	tx, err = conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, "INSERT INTO t VALUES (3)")
	require.NoError(t, err)
	require.NoError(t, tx.Rollback())

	// Deprecated driver.Conn.Begin also uses d.gmsCtx directly.
	require.NoError(t, conn.Raw(func(raw any) error {
		d := raw.(*DoltConn)
		dtx, err := d.Begin()
		require.NoError(t, err)
		_, err = d.ExecContext(ctx, "INSERT INTO t VALUES (4)", nil)
		require.NoError(t, err)
		require.NoError(t, dtx.Commit())
		return nil
	}))

	rows, err := conn.QueryContext(ctx, "SELECT pk FROM t ORDER BY pk")
	require.NoError(t, err)
	defer rows.Close()

	var pks []int
	for rows.Next() {
		var pk int
		require.NoError(t, rows.Scan(&pk))
		pks = append(pks, pk)
	}
	require.NoError(t, rows.Err())
	require.Equal(t, []int{1, 2, 4}, pks)
}

// TestBeginTxRollbackAfterSameContextCanceled verifies that when the same
// context is used to dial a connection and start a transaction (as database/sql
// does on db.BeginTx when opening a fresh connection), canceling that context
// still allows driver.Tx.Rollback to succeed cleanly.
func TestBeginTxRollbackAfterSameContextCanceled(t *testing.T) {
	connector, err := NewConnector(Config{
		Directory:   t.TempDir(),
		CommitName:  "test",
		CommitEmail: "test@example.com",
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, connector.Close())
	})

	setupConn, err := connector.Connect(t.Context())
	require.NoError(t, err)
	dSetup := setupConn.(*DoltConn)
	for _, q := range []string{
		"CREATE DATABASE test",
		"USE test",
		"CREATE TABLE t (pk INT PRIMARY KEY)",
	} {
		_, err := dSetup.ExecContext(t.Context(), q, nil)
		require.NoError(t, err)
	}
	require.NoError(t, setupConn.Close())

	txCtx, cancel := context.WithCancel(t.Context())
	rawConn, err := connector.Connect(txCtx)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, rawConn.Close())
	})
	dConn := rawConn.(*DoltConn)
	_, err = dConn.ExecContext(txCtx, "USE test", nil)
	require.NoError(t, err)

	dtx, err := dConn.BeginTx(txCtx, driver.TxOptions{})
	require.NoError(t, err)
	_, err = dConn.ExecContext(txCtx, "INSERT INTO t VALUES (1)", nil)
	require.NoError(t, err)

	cancel()
	require.NoError(t, dtx.Rollback())

	db := sql.OpenDB(connector)
	t.Cleanup(func() {
		require.NoError(t, db.Close())
	})
	var count int
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM test.t").Scan(&count))
	require.Equal(t, 0, count)
}
