package power

import "forge.lomia.uk/CarbonC/deardev/internal/config"

// OptionsFromConfig converts effective configuration into guard options.
func OptionsFromConfig(cfg config.PowerConfig) Options {
	return Options{
		Enabled:             config.BoolVal(cfg.Enabled, true),
		GracePeriod:         cfg.GracePeriod.Std(),
		IdleThreshold:       cfg.IdleThreshold.Std(),
		CheckSSH:            config.BoolVal(cfg.CheckSSH, true),
		CheckDesktopIdle:    config.BoolVal(cfg.CheckDesktopIdle, true),
		WatchProcesses:      cfg.WatchProcesses,
		PreShutdownCheckCmd: cfg.PreShutdownCheckCmd,
		PoweroffCmd:         cfg.PoweroffCmd,
		AllowAgentShutdown:  cfg.AllowAgentShutdown,
		NotifyDesktop:       config.BoolVal(cfg.NotifyDesktop, true),
	}
}
