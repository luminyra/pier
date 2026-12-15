package pier_test

import (
	"fmt"

	pier "github.com/luminyra/pier/api"
)

// A backend reads what pier says of a forwarded request from the headers of
// the dove message, and pushes to the caller's devices by their user key.
func Example() {
	headers := map[string]string{"Pier-Command": "65537", "Pier-Method": "1", "Pier-Node": "pier-0", "Pier-Transport": "tcp"}
	req, err := pier.ReadRequest(headers)
	if err != nil {
		panic(err)
	}
	fmt.Println(req.Service(), req.Method(), req.Node)
	fmt.Println(pier.UserKey("01J9ZQ4M3V6B7N8P9R0S1T2U3W", "ada"))
	// Output:
	// 1 1 pier-0
	// 01J9ZQ4M3V6B7N8P9R0S1T2U3W:ada
}

// A client decodes the payload of a failed Response.
func ExampleParseError() {
	e, err := pier.ParseError([]byte(`{"code":"PIER_RATE_LIMITED"}`))
	if err != nil {
		panic(err)
	}
	fmt.Println(e.Code == pier.CodeRateLimited)
	// Output: true
}
