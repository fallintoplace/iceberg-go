<!--
  ~ Licensed to the Apache Software Foundation (ASF) under one
  ~ or more contributor license agreements.  See the NOTICE file
  ~ distributed with this work for additional information
  ~ regarding copyright ownership.  The ASF licenses this file
  ~ to you under the Apache License, Version 2.0 (the
  ~ "License"); you may not use this file except in compliance
  ~ with the License.  You may obtain a copy of the License at
  ~
  ~   http://www.apache.org/licenses/LICENSE-2.0
  ~
  ~ Unless required by applicable law or agreed to in writing,
  ~ software distributed under the License is distributed on an
  ~ "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  ~ KIND, either express or implied.  See the License for the
  ~ specific language governing permissions and limitations
  ~ under the License.
-->

# Install

Add Apache Iceberg Go to a Go module. For an example that creates, writes,
and reads a table, see [Getting Started](./getting-started.md).

## Requirements

<div class="warning">
Go 1.25 or later is required to build.
</div>

## Installation

If you are starting a new project, create a Go module first:

```sh
mkdir iceberg-go-example
cd iceberg-go-example
go mod init example.com/iceberg-go-example
```

If your project already has a `go.mod` file, use its directory instead.

Add the library as a dependency:

```sh
go get github.com/apache/iceberg-go@latest
```

Import it in your Go code:

```go
import "github.com/apache/iceberg-go"
```

## Command-line tool

Adding the library does not install the `iceberg` CLI. Install the CLI
separately with a version suffix:

```sh
go install github.com/apache/iceberg-go/cmd/iceberg@latest
```

See the [CLI guide](./cli.md) for commands and catalog configuration.
