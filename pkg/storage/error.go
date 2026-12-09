package storage

import "fmt"

var ErrNotFound error = fmt.Errorf("ErrNotFound")
var ErrUniqueConstraint error = fmt.Errorf("ErrUniqueConstraint")

// ErrProcessDefinitionDeleted refuses to store a process definition under the
// key of one the storage deleted (ProcessDefinitionDeleter), unless it forgot
// the deletion since (ProcessDefinitionStorageWriter.ForgetProcessDefinitionDeletion).
var ErrProcessDefinitionDeleted error = fmt.Errorf("process definition is deleted")
