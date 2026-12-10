package cli

import (
	"errors"

	"github.com/schollz/croc/v11/internal/cli"
)

func receiveCommand() *cli.Command {
	return &cli.Command{
		Name:      "receive",
		Usage:     "receive a file, optionally play it while downloading",
		ArgsUsage: "[code]",
		Flags: []cli.Flag{
			&cli.BoolFlag{Name: "play", Usage: "serve completed file chunks on a loopback HTTP URL until Ctrl+C"},
			&cli.StringFlag{Name: "code", Aliases: []string{"c"}, Usage: "receive code (or CROC_SECRET)"},
		},
		Action: func(c *cli.Context) error {
			if c.Args().Len() > 1 || (c.Args().Present() && c.IsSet("code")) {
				return errors.New("receive accepts one code argument or --code")
			}
			return receive(c)
		},
	}
}
