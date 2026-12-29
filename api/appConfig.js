const { wrpcCall } = require("./_rpc");

module.exports = async function handler(_req, res) {
  try {
    const infoResp = await wrpcCall("GetInfo");
    const info = (infoResp && infoResp.GetInfo) || {};
    res.setHeader("Cache-Control", "s-maxage=30, stale-while-revalidate=60");
    res.status(200).json({
      jiopadVersion: info.server_version || "0.1.0",
      processingVersion: "wrpc-direct-1.0",
      network: info.network_name || "jio-testnet-10",
      apiVersion: "1.0.0",
    });
  } catch (err) {
    res.status(502).json({ error: String(err.message || err) });
  }
};
