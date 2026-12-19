package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/darkharrbor/darkharrbor/internal/arrsetup"
	"github.com/darkharrbor/darkharrbor/internal/config"
)

// runProwlarrMediaTagCommand creates the Prowlarr tag that holds DH's music,
// audiobook and e-book indexers (D-191, NEXT #2654), seeds it once and saves
// the label to the configure-managed settings file (NEXT #9101).
func runProwlarrMediaTagCommand(args []string) int {
	fs := flag.NewFlagSet("prowlarr-media-tag", flag.ContinueOnError)
	label := fs.String("label", "", "tag label (default: HARRBOR_PROWLARR_MEDIA_TAG, else "+arrsetup.DefaultMediaTag+")")
	timeout := fs.Duration("timeout", 2*time.Minute, "whole-run timeout")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintln(os.Stderr, "prowlarr-media-tag: configuration load failed")
		return 1
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	return prowlarrMediaTag(ctx, os.Stdout, os.Stderr, cfg, *label, config.TuningPath())
}

func prowlarrMediaTag(ctx context.Context, out, errOut io.Writer, cfg *config.Config, label, tuningPath string) int {
	if !cfg.SelectionMode() {
		fmt.Fprintln(errOut, "prowlarr-media-tag: HARRBOR_PROWLARR_BASE_URL and HARRBOR_PROWLARR_API_KEY are required")
		return 1
	}
	label = strings.TrimSpace(label)
	if label == "" {
		label = strings.TrimSpace(cfg.Prowlarr.MediaTag)
	}
	if label == "" {
		label = arrsetup.DefaultMediaTag
	}
	res, err := arrsetup.EnsureProwlarrMediaTag(ctx, cfg.Prowlarr.BaseURL, cfg.Prowlarr.APIKey, cfg.Server.BaseURL, label)
	if err != nil {
		// Print the failing stage only: Prowlarr error bodies are not echoed.
		stage, _, _ := strings.Cut(err.Error(), ":")
		if len(res.Tagged) == 0 {
			// The tag is still on no indexer, so a re-run seeds it.
			fmt.Fprintf(errOut, "prowlarr-media-tag: %s failed; re-run to finish, or add the indexers to the tag in Prowlarr\n", stage)
			return 1
		}
		// Some indexers already carry the tag, so a re-run treats it as in use
		// and leaves it unchanged: the rest must be added by hand.
		fmt.Fprintf(errOut, "prowlarr-media-tag: %s failed after tagging %d indexers (%s); a re-run will not add the rest, so add the remaining music/book indexers to tag %q in Prowlarr\n",
			stage, len(res.Tagged), strings.Join(res.Tagged, ", "), label)
		return 1
	}
	switch {
	case res.Created:
		fmt.Fprintf(out, "OK created tag %q (id %d); tagged %d indexers: %s\n",
			label, res.TagID, len(res.Tagged), strings.Join(res.Tagged, ", "))
	case len(res.Tagged) > 0:
		fmt.Fprintf(out, "OK seeded empty tag %q (id %d); tagged %d indexers: %s\n",
			label, res.TagID, len(res.Tagged), strings.Join(res.Tagged, ", "))
	default:
		fmt.Fprintf(out, "OK tag %q (id %d) already exists; left unchanged\n", label, res.TagID)
	}
	if strings.EqualFold(strings.TrimSpace(cfg.Prowlarr.MediaTag), label) {
		return 0
	}
	// Music/book searches only use the tag once DH knows its label: save it
	// to the settings file the daemon reads at start, keeping every other key.
	if err := saveMediaTag(tuningPath, label); err != nil {
		fmt.Fprintf(errOut, "prowlarr-media-tag: saving the tag to %s failed (%v); set HARRBOR_PROWLARR_MEDIA_TAG=%s by hand\n", tuningPath, err, label)
		return 1
	}
	fmt.Fprintf(out, "OK saved HARRBOR_PROWLARR_MEDIA_TAG=%s to %s; restart DarkHarrbor to use it\n", label, tuningPath)
	return 0
}

func saveMediaTag(path, label string) error {
	values, err := config.ReadTuning(path)
	if err != nil {
		return err
	}
	values["HARRBOR_PROWLARR_MEDIA_TAG"] = label
	return config.WriteTuning(path, values)
}
