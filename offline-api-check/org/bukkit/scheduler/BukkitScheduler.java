// Compile-only signature shim; not the genuine Paper API. Never ship in the plugin.
package org.bukkit.scheduler;
public interface BukkitScheduler { BukkitTask runTask(org.bukkit.plugin.Plugin plugin, Runnable task); }
