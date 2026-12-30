const { wrpcCall, buildDagWindow } = require("./_rpc");

module.exports = async function handler(req, res) {
  try {
    const startHeight = parseInt((req.query && req.query.startHeight) || "0", 10);
    const endHeight = parseInt((req.query && req.query.endHeight) || "20", 10);
    const diff = Math.max(1, endHeight - startHeight);
    const dagResp = await wrpcCall("GetBlockDagInfo");
    const dag = dagResp && dagResp.GetBlockDagInfo;
    if (!dag) {
      res.status(502).json({ error: "Empty GetBlockDagInfo response" });
      return;
    }
    const seeds = dag.sink ? [dag.sink] : dag.tip_hashes || [];
    const data = await buildDagWindow(seeds, diff);
    res.setHeader("Cache-Control", "s-maxage=10, stale-while-revalidate=30");
    res.status(200).json(data);
  } catch (err) {
    res.status(502).json({ error: String(err.message || err) });
  }
};
