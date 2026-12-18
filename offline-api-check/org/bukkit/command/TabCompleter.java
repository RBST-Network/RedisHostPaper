// Compile-only signature shim; not the genuine Paper API. Never ship in the plugin.
package org.bukkit.command;
public interface TabCompleter { java.util.List<String> onTabComplete(CommandSender sender, Command command, String alias, String[] args); }
