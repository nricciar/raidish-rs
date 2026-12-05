//! The `map` and `metaslabs` commands' terminal pictures of a pool.

use crate::disk::PoolDevice;
use crate::fs::FileSystem;
use crate::inspect::BlockKind;
use crate::role::Role;

/// Terminal colors and symbols of the block kinds.
fn color(k: BlockKind) -> &'static str {
    match k {
        BlockKind::Superblock => "\x1b[48;5;196m", // Bright red background
        BlockKind::Uberblock => "\x1b[48;5;208m",  // Orange background
        BlockKind::SpaceMap => "\x1b[48;5;220m",   // Gold background
        BlockKind::ObjectTable => "\x1b[48;5;39m", // Bright blue background
        BlockKind::Directory => "\x1b[48;5;51m",   // Cyan background
        BlockKind::Data => "\x1b[48;5;34m",        // Green background
        BlockKind::Other => "\x1b[48;5;65m",       // Dull green background
        BlockKind::Free => "\x1b[48;5;240m",       // Dark gray background
        BlockKind::Slack => "\x1b[48;5;236m",      // Darker gray background
    }
}

fn symbol(k: BlockKind) -> &'static str {
    match k {
        BlockKind::Superblock => "S",
        BlockKind::Uberblock => "U",
        BlockKind::SpaceMap => "M",
        BlockKind::ObjectTable => "I",
        BlockKind::Directory => "N",
        BlockKind::Data => "D",
        BlockKind::Other => "o",
        BlockKind::Free => "·",
        BlockKind::Slack => " ",
    }
}

/// Get terminal dimensions, defaulting to 80x24 if detection fails
fn get_terminal_dimensions() -> (usize, usize) {
    if let Some((w, h)) = term_size::dimensions() {
        (w, h)
    } else {
        (80, 24)
    }
}

/// The map's grid for a pool of `total_blocks` on a `term_width` x
/// `term_height` terminal: its width and height in characters and how many
/// blocks each stands for. At least one column, however narrow the
/// terminal (H-9: a width of 14 or less left none, and the map's rows
/// never advanced).
fn grid(total_blocks: u64, term_width: usize, term_height: usize) -> (usize, usize, u64) {
    // Room for the row labels and margins.
    let width = term_width.saturating_sub(14).max(1);
    // Room for the headers, legend, statistics and footer.
    let height = term_height.saturating_sub(20).max(10);
    let cells = (width * height) as u64;
    (width, height, total_blocks.div_ceil(cells).max(1))
}

/// Display a visual map of `fs`'s block usage.
pub async fn display_block_map<D: PoolDevice, R: Role>(fs: &FileSystem<D, R>) {
    let superblock = fs.superblock();

    const RESET: &str = "\x1b[0m";

    let total_blocks = superblock.total_blocks;
    let (term_width, term_height) = get_terminal_dimensions();

    let (available_width, available_height, blocks_per_char) =
        grid(total_blocks, term_width, term_height);

    println!("\n╔═══════════════════════════════════════════════════════════════════════════╗");
    println!("║                          RAIDZ BLOCK USAGE MAP                             ║");
    println!("╚═══════════════════════════════════════════════════════════════════════════╝");
    println!();
    println!(
        "Total Blocks: {}  |  Blocks per char: {}  |  Grid: {}x{} ({}x{} terminal)",
        total_blocks, blocks_per_char, available_width, available_height, term_width, term_height
    );
    println!();

    let (layout, _) = fs.layout().await;
    let totals = layout.totals();

    // Print legend
    println!("Legend:");
    for (i, kind) in BlockKind::ALL.iter().enumerate() {
        let count = totals[i];
        let percentage = (count as f64 / total_blocks as f64) * 100.0;
        println!(
            "  {}{} {}{} - {:>6} blocks ({:>5.1}%)",
            color(*kind),
            symbol(*kind),
            RESET,
            kind.name(),
            count,
            percentage
        );
    }
    println!();

    // Print the map: each character is the kind most of its blocks are.
    println!("Block Map:");
    println!();
    let row_blocks = blocks_per_char * available_width as u64;
    let mut row_start = 0u64;
    while row_start < total_blocks {
        print!("{:>10} │ ", row_start);
        for b in layout.buckets(row_start, row_blocks, available_width) {
            let k = b.dominant();
            print!("{}{}{}", color(k), symbol(k), RESET);
        }
        println!();
        row_start += row_blocks;
    }

    println!();

    // Print orphaned block warning if any exist
    if let Ok(orphaned) = fs.find_orphaned_blocks().await
        && !orphaned.is_empty()
    {
        let total_orphaned: u64 = orphaned.iter().map(|e| e.len).sum();
        println!(
            "⚠️  WARNING: {} orphaned blocks detected in {} extents",
            total_orphaned,
            orphaned.len()
        );
        if orphaned.len() <= 10 {
            println!("   Orphaned extents:");
            for e in &orphaned {
                println!("     - Block {} (length {})", e.start, e.len);
            }
        }
    }

    println!();
}

/// Display `fs`'s metaslabs in detail.
pub async fn display_metaslab_info<D: PoolDevice, R: Role>(fs: &FileSystem<D, R>) {
    println!("\n╔═══════════════════════════════════════════════════════════════════════════╗");
    println!("║                         METASLAB INFORMATION                               ║");
    println!("╚═══════════════════════════════════════════════════════════════════════════╝\n");

    for (i, ms) in fs.metaslabs.iter().enumerate() {
        let ms = ms.read().await;
        let total_blocks = ms.block_count;
        let free_blocks = ms.free_blocks();
        let deferred_blocks = ms.pending_free_blocks();
        let allocated_blocks = total_blocks - free_blocks - deferred_blocks;
        let utilization = (allocated_blocks as f64 / total_blocks as f64) * 100.0;
        let fragmentation = ms.free_extents.len();
        if allocated_blocks == 0 && deferred_blocks == 0 {
            continue;
        }

        println!("Metaslab #{}", i);
        println!(
            "  Range: {} - {}",
            ms.start_block,
            ms.start_block + ms.block_count - 1
        );
        println!("  Total: {} blocks", total_blocks);
        println!("  Used:  {} blocks ({:.1}%)", allocated_blocks, utilization);
        println!(
            "  Free:  {} blocks in {} extents ({} deferred)",
            free_blocks, fragmentation, deferred_blocks
        );
        match ms.active_slot {
            Some(slot) => println!(
                "  Space map: slot {} synced at TXG {}{}",
                slot,
                ms.synced_txg,
                if ms.dirty { " (dirty)" } else { "" }
            ),
            None => println!("  Space map: never synced"),
        }

        // Draw a simple bar chart
        let bar_width = 50;
        let filled = ((utilization / 100.0) * bar_width as f64) as usize;
        print!("  [");
        for j in 0..bar_width {
            if j < filled {
                print!("█");
            } else {
                print!("░");
            }
        }
        println!("]");
        println!();
    }
}

#[cfg(test)]
mod tests {
    use super::grid;

    #[test]
    fn h9_a_narrow_terminal_still_gets_a_column() {
        for w in [0, 1, 14, 15] {
            let (width, _, per) = grid(1000, w, 24);
            assert!(width >= 1 && per >= 1, "width {}: {} x {}", w, width, per);
            // Every row covers blocks, so drawing ends.
            assert!(per * width as u64 > 0);
        }
        assert_eq!(grid(1000, 80, 24), (66, 10, 2));
        assert_eq!(grid(0, 80, 24).2, 1);
    }
}
