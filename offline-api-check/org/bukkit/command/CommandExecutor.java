// Compile-only signature shim; not the genuine Paper API. Never ship in the plugin.
package org.bukkit.command;
public interface CommandExecutor { boolean onCommand(CommandSender sender, Command command, String label, String[] args); }
