package storage

import (
	"errors"
	"fmt"
)

var ErrNotFound error = fmt.Errorf("ErrNotFound")
var ErrUniqueConstraint error = fmt.Errorf("ErrUniqueConstraint")

// ErrProcessDefinitionDeleted refuses to store a process definition under the
// key of one the storage deleted (ProcessDefinitionDeleter), unless it forgot
// the deletion since (ProcessDefinitionStorageWriter.ForgetProcessDefinitionDeletion).
var ErrProcessDefinitionDeleted = errors.New("process definition is deleted")
