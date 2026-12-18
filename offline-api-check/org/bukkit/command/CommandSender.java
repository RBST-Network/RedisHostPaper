// Compile-only signature shim; not the genuine Paper API. Never ship in the plugin.
package org.bukkit.command;
public interface CommandSender { boolean hasPermission(String permission); void sendMessage(String message); }
