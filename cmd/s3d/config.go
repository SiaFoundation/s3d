package main

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"go.uber.org/zap"
	"golang.org/x/term"
	"gopkg.in/yaml.v3"
)

type (
	// FileLog configures the file output of the logger.
	FileLog struct {
		Enabled bool            `yaml:"enabled"`
		Level   zap.AtomicLevel `yaml:"level"`
		Format  string          `yaml:"format"`
		// Path is the path of the log file.
		Path string `yaml:"path"`
	}

	// StdOutLog configures the standard output of the logger.
	StdOutLog struct {
		Level      zap.AtomicLevel `yaml:"level"`
		Enabled    bool            `yaml:"enabled"`
		Format     string          `yaml:"format"`
		EnableANSI bool            `yaml:"enableANSI"` //nolint:tagliatelle
	}
	// Log contains the configuration for the logger.
	Log struct {
		StdOut StdOutLog `yaml:"stdout"`
		File   FileLog   `yaml:"file"`
	}

	// S3 contains S3 related configuration.
	S3 struct {
		HostBases []string `yaml:"hostBases"`
		// TrustedProxies contains IPs and CIDRs whose forwarding headers are trusted.
		TrustedProxies []string `yaml:"trustedProxies"`
	}

	// Sia contains the configuration for the Sia backend.
	Sia struct {
		DiskUsageLimit uint64 `yaml:"diskUsageLimit"`
		// UploadThreads is the number of object groups uploaded to Sia
		// concurrently by the background upload loop.
		UploadThreads int `yaml:"uploadThreads"`
		// UploadDeadline is how long after a pending object was last modified
		// its group is uploaded regardless of wasted space. Zero disables the
		// deadline.
		UploadDeadline time.Duration `yaml:"uploadDeadline"`
		// DataShards is the number of shards each slab is split into.
		DataShards uint8 `yaml:"dataShards"`
		// ParityShards is the number of recovery shards added to each slab.
		ParityShards uint8 `yaml:"parityShards"`
	}

	// Config contains the configuration for S3d.
	Config struct {
		ApiAddress string `yaml:"apiAddress"`
		// ApiHttpsAddress is the address the S3 API is served on over TLS, using
		// a self-signed certificate generated at startup. HTTPS is disabled when
		// empty.
		ApiHttpsAddress string `yaml:"apiHTTPSAddress"`
		// AdminAddress is the address the admin API is served on. It must
		// differ from the HTTP and HTTPS S3 API addresses.
		AdminAddress string `yaml:"adminAddress"`
		// AdminPassword is the password required to access the admin API via
		// HTTP Basic authentication. It must not be empty.
		AdminPassword string `yaml:"adminPassword"`
		Directory     string `yaml:"directory"`
		Log           Log    `yaml:"log"`
		Sia           Sia    `yaml:"sia"`
		S3            S3     `yaml:"s3"`
	}
)

// LoadFile loads the configuration from the provided file path.
// If the file does not exist or cannot be decoded, an error is returned.
func LoadFile(fp string, cfg *Config) error {
	buf, err := os.ReadFile(fp)
	if err != nil {
		return fmt.Errorf("failed to read config file: %w", err)
	}

	r := bytes.NewReader(buf)
	dec := yaml.NewDecoder(r)
	dec.KnownFields(true)

	return dec.Decode(cfg)
}

func runConfigCmd(fp string) {
	fmt.Println("s3d Configuration Wizard")
	fmt.Println("This wizard will help you configure s3d for the first time.")
	fmt.Println("You can always change these settings with the config command or by editing the config file.")

	if fp == "" {
		fp = configPath()
	}
	fp, err := filepath.Abs(fp)
	checkFatalError("failed to get absolute path of config file", err)

	fmt.Println("")
	fmt.Printf("Config Location %q\n", fp)

	if _, err := os.Stat(fp); err == nil {
		if !promptYesNo(fmt.Sprintf("%q already exists. Would you like to overwrite it?", fp)) {
			return
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		checkFatalError("failed to check if config file exists", err)
	} else {
		// ensure the config directory exists
		checkFatalError("failed to create config directory", os.MkdirAll(filepath.Dir(fp), 0700))
	}

	fmt.Println("")
	setDataDirectory()

	setAdminAPI()

	setAdvancedConfig()

	// write the config file
	f, err := os.Create(fp)
	checkFatalError("failed to create config file", err)
	defer f.Close()

	enc := yaml.NewEncoder(f)
	defer enc.Close()

	checkFatalError("failed to encode config file", enc.Encode(cfg))
	checkFatalError("failed to sync config file", f.Sync())

	fmt.Println("")
	fmt.Println("To create S3 access credentials, start s3d and run:")
	fmt.Println("  s3d users create <username>")
	fmt.Println("  s3d keys create <username>")
}

// ansiStyle wraps the output in ANSI escape codes if enabled.
func ansiStyle(style, output string) string {
	if cfg.Log.StdOut.EnableANSI {
		return fmt.Sprintf("\033[%sm%s\033[0m", style, output)
	}
	return output
}

func configPath() string {
	if str := os.Getenv(configFileEnvVar); str != "" {
		return str
	}

	switch runtime.GOOS {
	case "windows":
		return filepath.Join(os.Getenv("APPDATA"), "s3d", "s3d.yml")
	case "darwin":
		return filepath.Join(os.Getenv("HOME"), "Library", "Application Support", "s3d", "s3d.yml")
	case "linux", "freebsd", "openbsd":
		return filepath.Join(string(filepath.Separator), "etc", "s3d", "s3d.yml")
	default:
		return "s3d.yml"
	}
}

func copyRestoreConfig(src, dir string) error {
	data, err := os.ReadFile(src)
	if err != nil {
		return err
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return err
	} else if err := setConfigDirectory(&doc, dir); err != nil {
		return err
	}
	data, err = yaml.Marshal(&doc)
	if err != nil {
		return err
	}

	dst := filepath.Join(dir, "s3d.yml")
	f, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err := errors.Join(err, f.Sync(), f.Close()); err != nil {
		return errors.Join(err, os.Remove(dst))
	}
	return syncDir(dir)
}

func setConfigDirectory(doc *yaml.Node, dir string) error {
	if len(doc.Content) == 0 {
		return errors.New("empty config file")
	}
	fields := doc.Content[0]
	if fields.ShortTag() == "!!null" {
		*fields = yaml.Node{Kind: yaml.MappingNode}
	} else if fields.Kind != yaml.MappingNode {
		return errors.New("expected a YAML mapping in the config file")
	}

	for i := 0; i < len(fields.Content); i += 2 {
		var key string
		if err := fields.Content[i].Decode(&key); err != nil {
			return err
		} else if key != "directory" {
			continue
		}
		value := fields.Content[i+1]
		if value.Anchor != "" {
			expandConfigAliases(fields, value)
		}
		value.SetString(dir)
		return nil
	}

	key := &yaml.Node{Kind: yaml.ScalarNode, Value: "directory"}
	value := new(yaml.Node)
	value.SetString(dir)
	fields.Content = append(fields.Content, key, value)
	return nil
}

func expandConfigAliases(node, target *yaml.Node) {
	if node.Alias == target {
		node.Kind = target.Kind
		node.Tag = target.Tag
		node.Style = target.Style
		node.Value = target.Value
		node.Content = target.Content
		node.Alias = nil
		return
	}
	for _, child := range node.Content {
		expandConfigAliases(child, target)
	}
}

func humanList(s []string, sep string) string {
	if len(s) == 0 {
		return ""
	} else if len(s) == 1 {
		return fmt.Sprintf(`%q`, s[0])
	} else if len(s) == 2 {
		return fmt.Sprintf(`%q %s %q`, s[0], sep, s[1])
	}

	var sb strings.Builder
	for i, v := range s {
		if i != 0 {
			sb.WriteString(", ")
		}
		if i == len(s)-1 {
			sb.WriteString("or ")
		}
		sb.WriteString(`"`)
		sb.WriteString(v)
		sb.WriteString(`"`)
	}
	return sb.String()
}

func setAdvancedConfig() {
	fmt.Println("")
	if !promptYesNo("Would you like to configure advanced settings?") {
		return
	}

	fmt.Println("")
	fmt.Println("Advanced settings are used to configure S3d's behavior.")
	fmt.Println("You can leave these settings blank to use the defaults.")
	fmt.Println("")

	// http address of the S3 API
	fmt.Println("The HTTP address is used to serve the S3 API.")
	fmt.Println("It should only be exposed to the public internet via an https reverse proxy")
	for {
		addr := setListenAddress("HTTP Address", cfg.ApiAddress, false)
		if addr == cfg.AdminAddress {
			stdoutError("The HTTP address must differ from the admin API address.")
			continue
		}
		cfg.ApiAddress = addr
		break
	}

	// https address of the S3 API
	fmt.Println("")
	fmt.Println("The HTTPS address serves the S3 API with a self-signed certificate that is")
	fmt.Println("generated on every start and never written to disk. Clients must skip")
	fmt.Println(`certificate verification. Leave blank to keep the current setting or enter "none" to disable HTTPS.`)
	for {
		addr := setListenAddress("HTTPS Address", cfg.ApiHttpsAddress, true)
		if addr == cfg.ApiAddress && addr != "" {
			stdoutError("The HTTPS address must differ from the HTTP address.")
			continue
		} else if addr == cfg.AdminAddress && addr != "" {
			stdoutError("The HTTPS address must differ from the admin API address.")
			continue
		}
		cfg.ApiHttpsAddress = addr
		break
	}
}

func setAdminAPI() {
	fmt.Println("")
	fmt.Println("The admin API serves Prometheus metrics about the upload pipeline and snapshots on a separate HTTP address.")

	if cfg.AdminAddress == "" {
		cfg.AdminAddress = "127.0.0.1:8001"
	}
	for {
		addr := setListenAddress("Admin API Address", cfg.AdminAddress, false)
		if addr == cfg.ApiAddress || (cfg.ApiHttpsAddress != "" && addr == cfg.ApiHttpsAddress) {
			stdoutError("The admin API address must differ from the HTTP and HTTPS S3 API addresses.")
			continue
		}
		cfg.AdminAddress = addr
		break
	}

	for {
		prompt := "Enter admin API password"
		if cfg.AdminPassword != "" {
			prompt += " (leave blank to keep the current password)"
		}
		password := readPasswordInput(prompt)
		if password != "" {
			cfg.AdminPassword = password
			return
		} else if cfg.AdminPassword != "" {
			return
		}
		stdoutError("The admin API password must not be empty.")
	}
}

func setListenAddress(context string, current string, allowEmpty bool) string {
	// will continue to prompt until a valid value is entered
	for {
		input := readInput(fmt.Sprintf("%s (currently %q)", context, current))
		if input == "" {
			if allowEmpty || current != "" {
				return current
			}
			stdoutError(fmt.Sprintf("Invalid %s %q: must not be empty", context, input))
			continue
		} else if allowEmpty && strings.EqualFold(input, "none") {
			return ""
		}

		host, port, err := net.SplitHostPort(input)
		if err != nil {
			stdoutError(fmt.Sprintf("Invalid %s port %q: %s", context, input, err.Error()))
			continue
		}

		n, err := strconv.Atoi(port)
		if err != nil {
			stdoutError(fmt.Sprintf("Invalid %s port %q: %s", context, input, err.Error()))
			continue
		} else if n < 0 || n > 65535 {
			stdoutError(fmt.Sprintf("Invalid %s port %q: must be between 0 and 65535", context, input))
			continue
		}
		return net.JoinHostPort(host, port)
	}
}

// stdin is shared by every prompt. A reader per call would buffer past the
// line it returns and drop the rest, so chained prompts only work when a
// terminal feeds them one line at a time.
var stdin = bufio.NewReader(os.Stdin)

func readInput(context string) string {
	fmt.Printf("%s: ", context)
	input, err := stdin.ReadString('\n')
	checkFatalError("failed to read input", err)
	return strings.TrimSpace(input)
}

// readPasswordInput reads a password from stdin.
func readPasswordInput(context string) string {
	fmt.Printf("%s: ", context)
	input, err := term.ReadPassword(int(os.Stdin.Fd()))
	checkFatalError("failed to read password input", err)
	fmt.Println("")
	return string(input)
}

func promptQuestion(question string, answers []string) string {
	for {
		input := readInput(fmt.Sprintf("%s (%s)", question, strings.Join(answers, "/")))
		for _, answer := range answers {
			if strings.EqualFold(input, answer) {
				return answer
			}
		}
		fmt.Println(ansiStyle("31", fmt.Sprintf("Answer must be %s", humanList(answers, "or"))))
	}
}

func promptYesNo(question string) bool {
	answer := promptQuestion(question, []string{"yes", "no"})
	return strings.EqualFold(answer, "yes")
}

func setDataDirectory() {
	if cfg.Directory == "" {
		cfg.Directory = "."
	}

	dir, err := filepath.Abs(cfg.Directory)
	checkFatalError("failed to get absolute path of data directory", err)

	if os.Getenv(dataDirEnvVar) != "" {
		cfg.Directory = dir
		fmt.Println(ansiStyle("33", "The data directory is set to "+dir+" by "+dataDirEnvVar+" and will be saved to the config file."))
		fmt.Println(ansiStyle("33", "A directory in the config file is ignored while that variable is set."))
		return
	}

	fmt.Println("The data directory is where s3d will store its metadata.")
	fmt.Println("This directory should be on a fast, reliable storage device, preferably an SSD.")
	fmt.Println("")

	_, existsErr := os.Stat(filepath.Join(cfg.Directory, "s3d.db"))
	dataExists := existsErr == nil
	if dataExists {
		fmt.Println(ansiStyle("33", "There is existing data in the data directory."))
		fmt.Println(ansiStyle("33", "If you change your data directory, you will need to manually move the data from your old data directory to your new one."))
	}

	if !promptYesNo("Would you like to change the data directory? (Current: " + dir + ")") {
		return
	}
	cfg.Directory = readInput("Enter data directory")
	if cfg.Directory != "" {
		cfg.Directory, err = filepath.Abs(cfg.Directory)
		checkFatalError("failed to get absolute path of data directory", err)
	}
}

// stdoutError prints an error message to stdout
func stdoutError(msg string) {
	if cfg.Log.StdOut.EnableANSI {
		fmt.Println(ansiStyle("31", msg))
	} else {
		fmt.Println(msg)
	}
}
