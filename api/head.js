const { wrpcCall, bytesToHex, buildDagWindow } = require("./_rpc");

const isZero = (h) => !h || /^0+$/.test(bytesToHex(h));

module.exports = async function handler(req, res) {
  try {
    const heightDifference = parseInt((req.query && req.query.heightDifference) || "20", 10);
    const dagResp = await wrpcCall("GetBlockDagInfo");
    const dag = dagResp && dagResp.GetBlockDagInfo;
    if (!dag) {
      res.status(502).json({ error: "Empty GetBlockDagInfo response" });
      return;
    }
    const seeds = [];
    if (!isZero(dag.sink)) seeds.push(dag.sink);
    if (Array.isArray(dag.tip_hashes)) {
      for (const t of dag.tip_hashes) {
        if (!isZero(t)) seeds.push(t);
      }
    }
    if (seeds.length === 0 && !isZero(dag.pruning_point_hash)) {
      seeds.push(dag.pruning_point_hash);
    }
    const data = await buildDagWindow(seeds, heightDifference);
    res.setHeader("Cache-Control", "s-maxage=1, stale-while-revalidate=2");
    res.status(200).json(data);
  } catch (err) {
    res.status(502).json({ error: String(err.message || err) });
  }
};
