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
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dolthub/dolt/go/libraries/doltcore/dbfactory"
	"github.com/dolthub/dolt/go/libraries/doltcore/dconfig"
	"github.com/dolthub/dolt/go/libraries/utils/config"
	"github.com/dolthub/dolt/go/libraries/utils/filesys"
	"github.com/stretchr/testify/require"
)

func TestEmitUsageEventRespectsMetricsDisabledConfig(t *testing.T) {
	tests := []struct {
		name         string
		globalConfig map[string]string
		localConfig  map[string]string
		expectDial   bool
	}{
		{name: "unset", expectDial: true},
		{name: "false", globalConfig: map[string]string{config.MetricsDisabled: "false"}, expectDial: true},
		{name: "true", globalConfig: map[string]string{config.MetricsDisabled: "true"}},
		{name: "unparseable", globalConfig: map[string]string{config.MetricsDisabled: "yes"}},
		{name: "true in database config", localConfig: map[string]string{config.MetricsDisabled: "true"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.expectDial, usageEventDialsMetricsHost(t, test.globalConfig, test.localConfig))
		})
	}
}

// usageEventDialsMetricsHost runs emitUsageEvent for a database whose last event is over 24 hours old, and reports
// whether it connected to the configured metrics host.
func usageEventDialsMetricsHost(t *testing.T, globalConfig, localConfig map[string]string) bool {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { listener.Close() })

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	var dialed atomic.Bool
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		dialed.Store(true)
		conn.Close()
		cancel()
	}()

	_, port, err := net.SplitHostPort(listener.Addr().String())
	require.NoError(t, err)
	fullGlobalConfig := map[string]string{
		config.MetricsHost:     "127.0.0.1",
		config.MetricsPort:     port,
		config.MetricsInsecure: "true",
	}
	for key, value := range globalConfig {
		fullGlobalConfig[key] = value
	}

	rootPath := t.TempDir()
	t.Setenv(dconfig.EnvDoltRootPath, rootPath)
	writeConfigFile(t, filepath.Join(rootPath, dbfactory.DoltDir, "config_global.json"), fullGlobalConfig)

	dir := t.TempDir()
	db, conn := initializeTestDatabaseConnectionAt(t, dir, false)
	require.NoError(t, conn.Close())
	require.NoError(t, db.Close())
	if localConfig != nil {
		writeConfigFile(t, filepath.Join(dir, "testdb", dbfactory.DoltDir, "config.json"), localConfig)
	}

	fs, err := filesys.LocalFilesysWithWorkingDir(dir)
	require.NoError(t, err)
	mrEnv, err := LoadMultiEnvFromDir(ctx, config.NewMapConfig(map[string]string{}), fs, ".", defaultDoltVersion,
		map[string]any{dbfactory.DisableSingletonCacheParam: struct{}{}})
	require.NoError(t, err)
	defer mrEnv.Close(context.Background())

	tempTableFilesDir, err := mrEnv.GetEnv("testdb").TempTableFilesDir()
	require.NoError(t, err)
	markerFile := filepath.Join(tempTableFilesDir, "dolt_embedded_metrics")
	require.NoError(t, os.WriteFile(markerFile, nil, 0644))
	expired := time.Now().Add(-2 * metricsInterval)
	require.NoError(t, os.Chtimes(markerFile, expired, expired))

	metricsDisabled.Store(false)
	metricsSent.Store(false)
	defer metricsDisabled.Store(true)
	emitUsageEvent(ctx, mrEnv)

	openFiles, supported, err := openFilesUnderDir(tempTableFilesDir)
	require.NoError(t, err)
	if supported {
		require.Empty(t, openFiles)
	}
	return dialed.Load()
}

func writeConfigFile(t *testing.T, path string, values map[string]string) {
	contents, err := json.Marshal(values)
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0755))
	require.NoError(t, os.WriteFile(path, contents, 0644))
}
