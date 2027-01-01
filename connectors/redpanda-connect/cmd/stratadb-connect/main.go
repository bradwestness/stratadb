// Command stratadb-connect runs a Redpanda Connect (Benthos) binary with the
// StrataDB input and output plugins pre-registered alongside core IO and pure processors.
package main

import (
	"context"

	_ "github.com/redpanda-data/benthos/v4/public/components/io"
	_ "github.com/redpanda-data/benthos/v4/public/components/pure"
	"github.com/redpanda-data/benthos/v4/public/service"

	_ "github.com/bradwestness/stratadb/connectors/redpanda-connect"
)

func main() {
	service.RunCLI(context.Background())
}
