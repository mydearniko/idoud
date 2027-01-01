package cli

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"runtime"
	"strconv"
	"strings"

	"golang.org/x/term"
)

const outputJSONSchemaVersion = 2
const unsetOutputModeValue = "\x00"

type primaryOutput struct {
	mode outputMode
}

type jsonEnvelope struct {
	SchemaVersion int         `json:"schema_version"`
	OK            bool        `json:"ok"`
	Type          string      `json:"type"`
	ExitCode      int         `json:"exit_code"`
	Result        *jsonResult `json:"result,omitempty"`
	Error         *jsonError  `json:"error,omitempty"`
	Help          *jsonHelp   `json:"help,omitempty"`
}

type jsonResult struct {
	URL       string `json:"url"`
	Path      string `json:"path,omitempty"`
	Name      string `json:"name,omitempty"`
	Source    string `json:"source"`
	KnownSize bool   `json:"known_size"`
	Size      *int64 `json:"size,omitempty"`
}

type jsonError struct {
	Code   string `json:"code"`
	Detail string `json:"detail"`
	Hint   string `json:"hint,omitempty"`
}

type jsonHelp struct {
	Text string `json:"text"`
}

func parseOutputMode(raw string) (outputMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case string(outputModeURL):
		return outputModeURL, nil
	case string(outputModeJSON):
		return outputModeJSON, nil
	case string(outputModeNone):
		return outputModeNone, nil
	default:
		return "", fmt.Errorf("unsupported mode %q (want: url, json, none)", raw)
	}
}

func detectRequestedOutputMode(args []string) outputMode {
	opts := options{}
	chunkSizeRaw := strconv.FormatInt(defaultChunkSize, 10)
	stdinSizeRaw := ""
	ipsRaw := ""
	outputRaw := unsetOutputModeValue
	progressRaw := string(progressModeAuto)
	jsonOutput := false
	nonInteractive := false
	helpAll := false
	fs := flag.NewFlagSet(cliCommandName(), flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	registerFlags(fs, &opts, &chunkSizeRaw, &stdinSizeRaw, &ipsRaw, &outputRaw, &progressRaw, &jsonOutput, &nonInteractive, &helpAll)
	valueFlags := flagValueNames(fs)

	// Help and parse errors can stop flag.Parse before the output flags.
	// Consume values just as the real parser does, including short aliases.
	for idx := 0; idx < len(args); idx++ {
		token := args[idx]
		if token == "--" {
			break
		}
		if len(token) < 2 || token[0] != '-' {
			continue
		}
		name, inline := splitFlagToken(token)
		_, value, _ := strings.Cut(token, "=")
		if _, needsValue := valueFlags[name]; needsValue && !inline {
			idx++
			if idx == len(args) {
				break
			}
			value = args[idx]
		}
		switch name {
		case "json", "j":
			if !inline {
				jsonOutput = true
			} else if enabled, err := strconv.ParseBool(value); err == nil {
				jsonOutput = enabled
			}
		case "output", "o":
			outputRaw = value
		case "download-output", "O":
			opts.downloadOutput = value
		}
	}
	if opts.downloadOutput == "-" {
		return outputModeNone
	}
	if jsonOutput || strings.EqualFold(strings.TrimSpace(outputRaw), string(outputModeJSON)) {
		return outputModeJSON
	}
	return outputModeURL
}

func (o primaryOutput) printHelp(text string) {
	if o.mode == outputModeJSON {
		o.writeJSON(jsonEnvelope{
			OK:   true,
			Type: "help",
			Help: &jsonHelp{
				Text: text,
			},
		})
		return
	}
	fmt.Fprintln(os.Stdout, text)
}

func (o primaryOutput) printSuccess(src *sourceFile, finalURL string) {
	if src.archive != nil {
		src.archive.print(os.Stderr)
	}
	switch o.mode {
	case outputModeNone:
		return
	case outputModeJSON:
		o.writeJSON(jsonEnvelope{
			OK:     true,
			Type:   "result",
			Result: jsonResultFromSource(src, finalURL),
		})
	default:
		fmt.Fprintln(os.Stdout, finalURL)
	}
}

// Two TTYs need not be the same terminal. Windows console handles for a
// process share its attached console and do not have regular file IDs.
func stdoutSharesProgressTerminal() bool {
	if runtime.GOOS == "windows" {
		return true
	}
	out, outErr := os.Stdout.Stat()
	errOut, err := os.Stderr.Stat()
	return outErr == nil && err == nil && os.SameFile(out, errOut)
}

func (o primaryOutput) printDownloadSuccess(path string, alreadyShown bool) {
	switch o.mode {
	case outputModeNone:
		return
	case outputModeJSON:
		o.writeJSON(jsonEnvelope{
			OK:   true,
			Type: "result",
			Result: &jsonResult{
				Path:      path,
				Source:    "download",
				KnownSize: false,
			},
		})
	default:
		if term.IsTerminal(int(os.Stdout.Fd())) {
			if alreadyShown && stdoutSharesProgressTerminal() {
				return
			}
			path = terminalText(path)
		}
		fmt.Fprintln(os.Stdout, path)
	}
}

func (o primaryOutput) printUsageError(err error) {
	hint := usageHint(err)
	if o.printJSONError(2, "usage_error", err.Error(), hint) {
		return
	}
	stderrWritef("error: %s", terminalText(err.Error()))
	if hint != "" {
		stderrWritef("hint: %s", hint)
	}
}

func (o primaryOutput) printInputError(err error) {
	if o.printJSONError(1, "input_error", err.Error(), "") {
		return
	}
	stderrLogf("error: %s", terminalText(err.Error()))
}

func (o primaryOutput) printDownloadError(err error) {
	if o.printJSONError(1, "download_failed", err.Error(), "") {
		return
	}
	stderrLogf("download failed: %s", terminalText(err.Error()))
}

func (o primaryOutput) printUploadError(err error) {
	if o.printJSONError(1, "upload_failed", err.Error(), "") {
		return
	}
	stderrLogf("upload failed: %s", terminalText(err.Error()))
}

func (o primaryOutput) printTransferCanceled(operation string) {
	operation = strings.TrimSpace(operation)
	if operation == "" {
		operation = "transfer"
	}
	if o.printJSONError(interruptExitCode, "transfer_canceled", operation+" canceled by interrupt", "") {
		return
	}
	stderrLogf("%s canceled", operation)
}

func (o primaryOutput) printJSONError(exitCode int, code, detail, hint string) bool {
	if o.mode != outputModeJSON {
		return false
	}
	o.writeJSON(jsonEnvelope{
		Type:     "error",
		ExitCode: exitCode,
		Error:    &jsonError{Code: code, Detail: detail, Hint: hint},
	})
	return true
}

func (o primaryOutput) writeJSON(payload jsonEnvelope) {
	payload.SchemaVersion = outputJSONSchemaVersion
	if err := encodeJSON(os.Stdout, payload); err != nil {
		stderrWritef("error: failed to encode JSON output: %v", err)
	}
}

func encodeJSON(w io.Writer, payload jsonEnvelope) error {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	return enc.Encode(payload)
}

func jsonResultFromSource(src *sourceFile, finalURL string) *jsonResult {
	result := &jsonResult{
		URL:       finalURL,
		Source:    "file",
		KnownSize: src != nil && src.knownSize,
	}
	if src == nil {
		return result
	}
	if src.fromStdin {
		result.Source = "stdin"
	}
	result.Name = src.uploadName
	if src.knownSize {
		size := src.size
		result.Size = &size
	}
	return result
}

func usageHint(err error) string {
	name := cliCommandName()
	switch {
	case errors.Is(err, errMissingInput):
		return fmt.Sprintf("pass a file path (%s <file>) or pipe data directly (cat <file> | %s)", name, name)
	default:
		return fmt.Sprintf("run `%s --help` for usage (`%s --help-all` shows advanced options)", name, name)
	}
}
