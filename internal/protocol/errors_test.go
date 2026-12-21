// Copyright 2018-2026 The Olric Authors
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

package protocol

import (
	"context"
	"errors"
	"fmt"
	"net"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

var errSomethingWentWrong = errors.New("something went wrong")

func TestProtocol_errWrongNumber(t *testing.T) {
	getCmd := NewGet("my-dmap", "my-key").Command(context.Background())
	cmd := stringToCommand(getCmd.String())

	err := errWrongNumber(cmd.Args)
	require.Equal(t, "wrong number of arguments for 'dm.get my-dmap my-key' command", err.Error())
}

func TestProtocol_GetPrefix(t *testing.T) {
	SetError("WRONG", errSomethingWentWrong)
	prefix := GetPrefix(errSomethingWentWrong)
	require.Equal(t, "WRONG", prefix)
}

func TestProtocol_GetError(t *testing.T) {
	SetError("WRONG", errSomethingWentWrong)
	err := GetError("WRONG")
	require.ErrorIs(t, err, errSomethingWentWrong)
}

// respError mimics an error returned by a RESP server. It implements redis.Error.
type respError string

func (e respError) Error() string { return string(e) }

func (respError) RedisError() {}

func TestProtocol_ConvertError(t *testing.T) {
	SetError("WRONG", errSomethingWentWrong)
	err := respError(fmt.Sprintf("WRONG %s", errSomethingWentWrong.Error()))
	cerr := ConvertError(err)
	require.ErrorIs(t, cerr, errSomethingWentWrong)
}

func TestProtocol_ConvertError_PreservesLocalErrors(t *testing.T) {
	opErr := &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}

	tests := []struct {
		name   string
		err    error
		target error
	}{
		{name: "DeadlineExceeded", err: context.DeadlineExceeded, target: context.DeadlineExceeded},
		{name: "Canceled", err: context.Canceled, target: context.Canceled},
		{name: "Wrapped DeadlineExceeded", err: fmt.Errorf("op failed: %w", context.DeadlineExceeded), target: context.DeadlineExceeded},
		{name: "net.OpError", err: opErr, target: syscall.ECONNREFUSED},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cerr := ConvertError(tc.err)
			require.Equal(t, tc.err, cerr)
			require.Equal(t, tc.err.Error(), cerr.Error())
			require.ErrorIs(t, cerr, tc.target)
		})
	}
}

func TestProtocol_ConvertError_GenericError(t *testing.T) {
	cerr := ConvertError(respError("ERR something"))
	require.EqualError(t, cerr, "something")
}

func TestProtocol_ConvertError_RemoteContextErrors(t *testing.T) {
	t.Run("DeadlineExceeded", func(t *testing.T) {
		cerr := ConvertError(respError("DEADLINEEXCEEDED context deadline exceeded"))
		require.ErrorIs(t, cerr, context.DeadlineExceeded)
	})

	t.Run("Canceled", func(t *testing.T) {
		cerr := ConvertError(respError("CANCELED context canceled"))
		require.ErrorIs(t, cerr, context.Canceled)
	})
}

func TestProtocol_GetPrefix_WrappedErrors(t *testing.T) {
	require.Equal(t, "DEADLINEEXCEEDED", GetPrefix(context.DeadlineExceeded))

	wrapped := fmt.Errorf("a: %w", fmt.Errorf("b: %w", context.Canceled))
	require.Equal(t, "CANCELED", GetPrefix(wrapped))

	require.Equal(t, GenericError, GetPrefix(errors.New("unknown")))
}
