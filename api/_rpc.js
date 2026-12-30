const net = require("net");

const RPC_HOST = process.env.JIOPAD_RPC_HOST || "82.67.67.39";
const RPC_PORT = parseInt(process.env.JIOPAD_RPC_PORT || "17110", 10);

// In-memory cache of immutable block headers for warm serverless invocations.
const blockCache = new Map();

function bytesToHex(arr) {
  if (!Array.isArray(arr)) return String(arr || "");
  return Buffer.from(arr).toString("hex");
}

function hexToBytes(hex) {
  const clean = String(hex).trim().toLowerCase().replace(/^0x/, "");
  if (clean.length !== 64) {
    throw new Error("Invalid 32-byte hex hash");
  }
  return Array.from(Buffer.from(clean, "hex"));
}

function wrpcCall(payload, timeoutMs = 6000) {
  return new Promise((resolve, reject) => {
    const socket = new net.Socket();
    const timer = setTimeout(() => {
      socket.destroy();
      reject(new Error("wRPC timeout"));
    }, timeoutMs);

    let rx = Buffer.alloc(0);
    let expectedLen = null;

    socket.on("error", (err) => {
      clearTimeout(timer);
      reject(err);
    });

    socket.on("data", (chunk) => {
      rx = Buffer.concat([rx, chunk]);
      if (expectedLen === null && rx.length >= 4) {
        expectedLen = rx.readUInt32LE(0);
      }
      if (expectedLen !== null && rx.length >= 4 + expectedLen) {
        clearTimeout(timer);
        const body = rx.subarray(4, 4 + expectedLen).toString("utf8");
        socket.end();
        try {
          resolve(JSON.parse(body));
        } catch (e) {
          reject(e);
        }
      }
    });

    socket.connect(RPC_PORT, RPC_HOST, () => {
      const data = Buffer.from(JSON.stringify(payload), "utf8");
      const frame = Buffer.allocUnsafe(4 + data.length);
      frame.writeUInt32LE(data.length, 0);
      data.copy(frame, 4);
      socket.write(frame);
    });
  });
}

async function fetchBlock(hashBytes) {
  const hex = bytesToHex(hashBytes);
  const cached = blockCache.get(hex);
  if (cached) return cached;

  const resp = await wrpcCall({
    GetBlock: { hash: hashBytes, include_transactions: false },
  });
  const blk = resp && resp.GetBlock ? resp.GetBlock.block : null;
  if (blk && blk.header) {
    blockCache.set(hex, blk);
    if (blockCache.size > 200) {
      const oldest = blockCache.keys().next().value;
      blockCache.delete(oldest);
    }
  }
  return blk;
}

async function buildDagWindow(seedHashesBytes, maxLevels) {
  const levels = Math.max(1, Math.min(maxLevels || 20, 40));
  const maxBlocks = Math.min(levels * 3, 60);
  const visited = new Map();
  const queue = [...seedHashesBytes];

  while (queue.length > 0 && visited.size < maxBlocks) {
    const batch = queue.splice(0, 6);
    const results = await Promise.all(
      batch.map((hb) => fetchBlock(hb).catch(() => null))
    );
    for (const blk of results) {
      if (!blk || !blk.header) continue;
      const hashHex = bytesToHex(blk.header.hash);
      if (visited.has(hashHex)) continue;
      visited.set(hashHex, blk);
      const directParents =
        Array.isArray(blk.header.parentsByLevel) && blk.header.parentsByLevel[0]
          ? blk.header.parentsByLevel[0]
          : [];
      for (const p of directParents) {
        const pHex = bytesToHex(p);
        if (!visited.has(pHex)) {
          queue.push(p);
        }
      }
    }
  }

  // Sort by blueScore ascending, then hash
  const rawBlocks = Array.from(visited.values()).sort((a, b) => {
    const ba = Number(a.header.blueScore || 0);
    const bb = Number(b.header.blueScore || 0);
    if (ba !== bb) return ba - bb;
    return bytesToHex(a.header.hash).localeCompare(bytesToHex(b.header.hash));
  });

  // Assign numeric IDs and group by height (blueScore)
  const hashToId = new Map();
  rawBlocks.forEach((blk, idx) => {
    hashToId.set(bytesToHex(blk.header.hash), idx + 1);
  });

  // Determine virtual selected parent chain from first seed
  const vspcSet = new Set();
  let curHex = seedHashesBytes.length > 0 ? bytesToHex(seedHashesBytes[0]) : null;
  while (curHex && visited.has(curHex) && !vspcSet.has(curHex)) {
    vspcSet.add(curHex);
    const blk = visited.get(curHex);
    const p0 =
      Array.isArray(blk.header.parentsByLevel) &&
      blk.header.parentsByLevel[0] &&
      blk.header.parentsByLevel[0][0]
        ? bytesToHex(blk.header.parentsByLevel[0][0])
        : null;
    curHex = p0;
  }

  const heightGroupCounts = new Map();
  const blockHeightGroupIndex = new Map();
  for (const blk of rawBlocks) {
    const h = Number(blk.header.blueScore || 0);
    const idx = heightGroupCounts.get(h) || 0;
    blockHeightGroupIndex.set(bytesToHex(blk.header.hash), idx);
    heightGroupCounts.set(h, idx + 1);
  }

  const blocks = rawBlocks.map((blk) => {
    const hashHex = bytesToHex(blk.header.hash);
    const id = hashToId.get(hashHex);
    const height = Number(blk.header.blueScore || 0);
    const directParents =
      Array.isArray(blk.header.parentsByLevel) && blk.header.parentsByLevel[0]
        ? blk.header.parentsByLevel[0]
        : [];
    const parentIds = directParents
      .map((p) => hashToId.get(bytesToHex(p)))
      .filter((pid) => pid !== undefined);
    const selectedParentId = parentIds.length > 0 ? parentIds[0] : null;
    const isVspc = vspcSet.has(hashHex);

    return {
      id,
      blockHash: hashHex,
      timestamp: Number(blk.header.timestamp || 0),
      parentIds,
      height,
      daaScore: Number(blk.header.daaScore || 0),
      heightGroupIndex: blockHeightGroupIndex.get(hashHex) || 0,
      selectedParentId,
      color: isVspc ? "blue" : "gray",
      isInVirtualSelectedParentChain: isVspc,
      mergeSetRedIds: [],
      mergeSetBlueIds: parentIds,
    };
  });

  const blockById = new Map(blocks.map((b) => [b.id, b]));
  const edges = [];
  for (const b of blocks) {
    for (const pid of b.parentIds) {
      const p = blockById.get(pid);
      if (!p) continue;
      edges.push({
        fromBlockId: b.id,
        toBlockId: p.id,
        fromHeight: b.height,
        toHeight: p.height,
        fromHeightGroupIndex: b.heightGroupIndex,
        toHeightGroupIndex: p.heightGroupIndex,
      });
    }
  }

  const heightGroups = Array.from(heightGroupCounts.entries())
    .sort((a, b) => a[0] - b[0])
    .map(([height, size]) => ({ height, size }));

  return { blocks, edges, heightGroups };
}

module.exports = {
  wrpcCall,
  bytesToHex,
  hexToBytes,
  buildDagWindow,
};
