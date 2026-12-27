//go:build !linux

package durable

import (
	"errors"
	"os"
)

var unsupported = errors.New("secure persistence requires Linux")

func NoLinks(string) error                                   { return unsupported }
func Check(string, bool) error                               { return unsupported }
func Verify(*os.File) error                                  { return unsupported }
func OpenPrivate(string, int, os.FileMode) (*os.File, error) { return nil, unsupported }
func ReadPrivate(string) ([]byte, error)                     { return nil, unsupported }
func Lock(string) (*os.File, error)                          { return nil, unsupported }
func OpenRegular(string) (*os.File, error)                   { return nil, unsupported }

var ErrUnsafePath = unsupported

func CheckOutput(string) error                     { return unsupported }
func OutputRoot(string, bool) (*os.File, error)    { return nil, unsupported }
func PublishOutput(*os.File, string, []byte) error { return unsupported }
func MultipleLinks(os.FileInfo) bool               { return false }
