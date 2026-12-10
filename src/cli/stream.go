package cli

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"strings"

	"github.com/schollz/croc/v11/internal/cli"
	"github.com/schollz/croc/v11/src/comm"
	"github.com/schollz/croc/v11/src/croc"
	log "github.com/schollz/croc/v11/src/logger"
	"github.com/schollz/croc/v11/src/models"
	"github.com/schollz/croc/v11/src/tcp"
	"github.com/schollz/croc/v11/src/termui"
)

func streamCommand() *cli.Command {
	return &cli.Command{
		Name:        "stream",
		Usage:       "send stdin live, or receive a live stream to stdout",
		Description: "without a code argument, send stdin; with a code argument or --receive, receive to stdout",
		ArgsUsage:   "[code]",
		Flags: []cli.Flag{
			&cli.StringFlag{Name: "code", Aliases: []string{"c"}, Usage: "stream code (also read from CROC_SECRET)"},
			&cli.BoolFlag{Name: "letters", Usage: "generate a letter-only sender code"},
			&cli.BoolFlag{Name: "receive", Usage: "receive using --code or CROC_SECRET without a positional code"},
			&cli.StringFlag{Name: "transport", Value: string(croc.TransportAuto), Usage: "sender data transport (auto, quic, relay)"},
		},
		HelpName: "croc stream",
		Action:   streamSession,
		OnUsageError: func(_ *cli.Context, err error, _ bool) error {
			return &StreamError{err: err}
		},
	}
}

// StreamError marks errors which the entry point must print on stderr so a
// stream consumer never receives diagnostics mixed into its binary payload.
type StreamError struct{ err error }

func (e *StreamError) Error() string { return e.err.Error() }
func (e *StreamError) Unwrap() error { return e.err }

func streamSession(c *cli.Context) (err error) {
	defer func() {
		if err != nil {
			err = &StreamError{err: err}
		}
	}()
	if c.Args().Len() > 1 {
		return errors.New("croc stream accepts a single receive code")
	}
	if c.Args().Present() && c.IsSet("code") {
		return errors.New("use either a positional receive code or --code")
	}
	receive := c.Bool("receive") || c.Args().Present()
	if receive && c.Bool("letters") {
		return errors.New("--letters applies only to a stream sender")
	}
	transport, err := croc.ParseTransportMode(c.String("transport"))
	if err != nil {
		return err
	}
	if transport == croc.TransportDERP {
		return errors.New("croc stream supports auto, quic or relay transport")
	}
	if receive && transport != croc.TransportAuto {
		return errors.New("--transport is sender-only; the stream receiver follows the negotiated transport")
	}

	// Set the destination before debug/relay helpers can emit diagnostics.
	// A pipe consumer must see only authenticated payload on stdout.
	log.SetOutput(termui.LoggerOutput(os.Stderr))
	setDebugLevel(c)
	comm.Socks5Proxy = c.String("socks5")
	comm.HttpProxy = c.String("connect")
	secret := strings.TrimSpace(c.String("code"))
	if c.Args().Present() {
		secret = strings.TrimSpace(c.Args().First())
	}
	if secret == "" {
		secret = strings.TrimSpace(os.Getenv("CROC_SECRET"))
	}
	if receive && secret == "" {
		return errors.New("a stream receiver requires a code argument, --code or CROC_SECRET")
	}
	options := croc.Options{
		IsSender: !receive, Streaming: true, SharedSecret: secret,
		Debug: c.Bool("debug"), Quiet: c.Bool("quiet"),
		RelayAddress: c.String("relay"), RelayAddress6: c.String("relay6"), RelayPassword: determinePass(c),
		Curve: c.String("curve"), Transport: transport,
		Confirm: c.Bool("confirm"), VerifySAS: newStreamSASVerifier(),
		Ask: c.Bool("ask"), OnlyLocal: c.Bool("local"), IP: c.String("ip"),
		DisableLocal: true, NoMultiplexing: true, DisableClipboard: true,
		NoCompress: true, NoUpdateCheck: true, ThrottleUpload: c.String("throttleUpload"),
	}
	if c.IsSet("relay") && c.IsSet("relay6") {
		return errors.New("croc stream accepts one explicit relay address")
	}
	publicRelay := usesPublicRelay(c, options)
	if c.IsSet("relay") || options.RelayAddress != models.DEFAULT_RELAY {
		options.RelayAddress6 = ""
	} else if c.IsSet("relay6") || options.RelayAddress6 != models.DEFAULT_RELAY6 {
		options.RelayAddress = ""
	}
	generatedPublicCode := !receive && secret == "" && publicRelay
	if !receive && secret == "" {
		relayIndex := 0
		if publicRelay {
			relayIndex, err = selectPublicRelay(c.Context, tcp.MeasureServerLatencyContext)
			if err != nil {
				return err
			}
		}
		options.SharedSecret, err = generateSendCode(c.Bool("letters"), relayIndex, publicRelay)
		if err != nil {
			return fmt.Errorf("generate stream code: %w", err)
		}
		if publicRelay {
			if err := assignPublicRelay(&options, relayIndex); err != nil {
				return err
			}
		}
	} else if publicRelay {
		if err := assignPublicRelayForCode(&options); err != nil {
			return err
		}
	}
	client, err := croc.NewCtx(c.Context, options)
	if err != nil {
		return err
	}
	if receive {
		return client.ReceiveStream(os.Stdout)
	}
	err = client.SendStream(os.Stdin)
	clearBestPublicRelayOnSendError(generatedPublicCode, err)
	return err
}

func newStreamSASVerifier() func(context.Context, croc.SASChallenge) (bool, error) {
	return func(ctx context.Context, challenge croc.SASChallenge) (bool, error) {
		// Stdin may contain ffmpeg output, so confirmation must use the terminal.
		device := "/dev/tty"
		if runtime.GOOS == "windows" {
			device = "CONIN$"
		}
		terminal, err := os.Open(device)
		if err != nil {
			return false, errors.New("stream confirmation requires a controlling terminal")
		}
		defer terminal.Close()
		stopRead := context.AfterFunc(ctx, func() { _ = terminal.Close() })
		defer stopRead()
		fmt.Fprintf(os.Stderr, "\nVerification words: %s %s\nCompare with the other peer. Do both words match? (y/N) ", challenge.Words[0], challenge.Words[1])
		answer, err := bufio.NewReader(terminal).ReadString('\n')
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		return approvesSAS(answer) && err == nil, err
	}
}
