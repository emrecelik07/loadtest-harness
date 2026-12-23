// Command gentokens writes a tokens file with N dummy credentials for the
// bundled mock server. They are random strings, not real logins: for a real
// target, produce tokens.json from your own auth system instead.
package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"

	"loadharness/pkg/harness"
)

func main() {
	n := flag.Int("n", 200, "number of tokens to generate")
	out := flag.String("out", "tokens.json", "output file (overwritten if it exists)")
	flag.Parse()

	if *n < 1 {
		log.Fatal("gentokens: -n must be at least 1")
	}

	tokens := make([]harness.TokenData, *n)
	for i := range tokens {
		suffix := make([]byte, 8)
		rand.Read(suffix) // never returns an error (see crypto/rand)
		tokens[i].AccessToken = fmt.Sprintf("demo-user-%05d-%s", i, hex.EncodeToString(suffix))
	}

	data, err := json.MarshalIndent(tokens, "", "  ")
	if err != nil {
		log.Fatalf("gentokens: %v", err)
	}
	if err := os.WriteFile(*out, append(data, '\n'), 0o600); err != nil {
		log.Fatalf("gentokens: %v", err)
	}
	fmt.Printf("wrote %d demo tokens to %s\n", *n, *out)
}
