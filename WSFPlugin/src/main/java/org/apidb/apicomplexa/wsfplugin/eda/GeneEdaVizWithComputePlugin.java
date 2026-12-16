package org.apidb.apicomplexa.wsfplugin.eda;

import java.io.BufferedInputStream;
import java.io.BufferedWriter;
import java.io.FileInputStream;
import java.io.FileWriter;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import javax.ws.rs.core.MediaType;

import org.apache.log4j.Logger;
import org.gusdb.fgputil.IoUtil;
import org.gusdb.fgputil.MapBuilder;
import org.gusdb.fgputil.client.ClientUtil;
import org.gusdb.fgputil.client.CloseableResponse;
import org.gusdb.fgputil.web.HttpMethod;
import org.gusdb.wsf.plugin.DelayedResultException;
import org.gusdb.wsf.plugin.PluginModelException;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;

public class GeneEdaVizWithComputePlugin extends AbstractEdaGenesPlugin {

  private static final Logger LOG = Logger.getLogger(GeneEdaVizWithComputePlugin.class);

  private enum EffectDirection {
    UP_AND_DOWN, UP_ONLY, DOWN_ONLY;

    static EffectDirection fromString(String s) {
      return switch (s == null ? "" : s) {
        case "upOnly"   -> UP_ONLY;
        case "downOnly" -> DOWN_ONLY;
        default         -> UP_AND_DOWN;
      };
    }
  }

  private static class Point {

    String pointId;
    String effectSize;
    String pValue;
    String adjustedPValue;

    @Override
    public String toString() {
      // column order must match dynamic column order defined in the model XML
      //LOG.info("Returning converted row [" + pointId + ", " + effectSize + ", " + pValue + ", " + adjustedPValue + "]");
      return pointId + "\t" + effectSize + "\t" + pValue + "\t" + (adjustedPValue == null ? NO_VALUE : adjustedPValue);
    }
  }

  // placeholder written to the tabular file when EDA supplies no adjusted p-value for a point
  private static final String NO_VALUE = "NA";

  // column positions in the tabular file (see Point.toString)
  private static final int EFFECT_SIZE_COL = 1;
  private static final int P_VALUE_COL = 2;
  private static final int ADJUSTED_P_VALUE_COL = 3;

  private double _effectSizeThreshold;
  private double _significanceThreshold;
  private boolean _useAdjustedPValue;
  private EffectDirection _effectDirection;
  private Path _tmpFile;

  @Override
  protected InputStream getEdaTabularDataStream(String edaBaseUrl, Map<String, String> authHeader)
      throws Exception {
    
    /** Expected analysis format
     * {
     *   "displayName":"Volcano plot example",
     *   "description":"",
     *   "descriptor":{
     *     "subset":{
     *       "descriptor":[],
     *       "uiSettings":{}
     *     },
     *     "computations":[{             <- computeJson
     *       "computationId":"9l2qi",
     *       "descriptor":{              <- computeDescriptor
     *         "type":"differentialabundance",  <- computeName
     *         "configuration":{                <- computeConfig
     *           "differentialAbundanceMethod":"Maaslin",
     *           "pValueFloor":"1e-200",
     *           "collectionVariable":{
     *             "entityId":"OBI_0002623",
     *             "collectionId":"EUPATH_0009253"
     *           },
     *           "comparator":{
     *             "variable":{
     *               "entityId":"EUPATH_0000096",
     *               "variableId":"EUPATH_0000639"
     *             },
     *             "groupA":[{
     *               "label":"Control"
     *             }],
     *             "groupB":[{
     *               "label":"Cystic fibrosis"
     *             }]
     *           }
     *         }
     *       },
     *       "visualizations":[{
     *         "visualizationId":"33f58eee-b3fa-4d38-8744-7c01d36d7729",
     *         "displayName":"Volcano Example",
     *         "descriptor":{           <- vizDescriptor
     *           "type":"volcanoplot",  <- vizName
     *           "configuration":{      <- vizConfig
     *             "effectSizeThreshold":1,
     *             "significanceThreshold":0.05,
     *             "useAdjustedPValue":false,       <- optional; filter on adjustedPValue instead of pValue
     *             "markerBodyOpacity":0.8
     *           },
     *           "thumbnail":"data:image/jpeg;base64,/9j/4AAQS2Q==",
     *           "currentPlotFilters":[]
     *         }
     *       }]
     *     }],
     *     "starredVariables":[],
     *     "dataTableConfig":{},
     *     "derivedVariables":[]
     *   },
     *   "isPublic":false
     * }
     */

    // break up analysis spec to find required pieces
    JSONArray filters = _analysisSpec
        .getJSONObject("descriptor")
        .getJSONObject("subset")
        .getJSONArray("descriptor");
    JSONObject computeJson = findVolcanoComputation(
        _analysisSpec.getJSONObject("descriptor").getJSONArray("computations"));
    JSONObject computeDescriptor = computeJson.getJSONObject("descriptor");
    String computeName = computeDescriptor.getString("type");
    JSONObject computeConfig = computeDescriptor.getJSONObject("configuration");

    JSONObject vizDescriptor = computeJson
        .getJSONArray("visualizations").getJSONObject(0)
        .getJSONObject("descriptor");
    String vizName = vizDescriptor.getString("type");
    JSONObject vizConfig = vizDescriptor.getJSONObject("configuration");

    // values to be used later to filter returned rows
    _effectSizeThreshold = vizConfig.getDouble("effectSizeThreshold");
    _significanceThreshold = vizConfig.getDouble("significanceThreshold");
    _useAdjustedPValue = vizConfig.optBoolean("useAdjustedPValue", false);
    _effectDirection = EffectDirection.fromString(vizConfig.optString("effectDirection", "upAndDown"));

    // make request with JSON like
    /**
     * {
     *   "studyId":"BONUS-1",
     *   "filters":[],
     *   "config":{},
     *   "computeConfig":{
     *     "differentialExpressionMethod":"DESeq",
     *     "pValueFloor":"1e-200",
     *     "collectionVariable":{
     *       "entityId":"OBI_0002623",
     *       "collectionId":"EUPATH_0009253"
     *     },
     *     "comparator":{
     *       "variable":{
     *         "entityId":"EUPATH_0000096",
     *         "variableId":"EUPATH_0009091"
     *       },
     *       "groupA":[{
     *         "label":"Homozygous F508del"
     *       }],
     *       "groupB":[{
     *         "label":"Heterozygous F508del"
     *       }]
     *     }
     *   }
     * }
     */

    String requestUrl = edaBaseUrl + "/apps/" + computeName + "/visualizations/" + vizName;
    JSONObject requestBody = new JSONObject()
        .put("studyId", _studyId)
        .put("filters", filters)
        .put("computeConfig", computeConfig)
        // assume viz settings are client-side only
        .put("config", new JSONObject());

    // first make sure the compute has complete results for us to import; if not, throw delayed result
    handleComputeStatus(edaBaseUrl, _studyId, filters, computeName, computeConfig, authHeader);

    _tmpFile = Files.createTempFile(_wdkModel.getModelConfig().getWdkTempDir(), "eda-" + computeName + "-" + vizName, ".tab");
    IoUtil.openPosixPermissions(_tmpFile);
    LOG.info("Wrote temp file to contain EDA output as tabular: " + _tmpFile);

    // make request to EDA for volcano plot data, convert JSON response to tabular, and write to temporary file
    try (InputStream in = ClientUtil
           .makeAsyncPostRequest(requestUrl, requestBody, MediaType.APPLICATION_JSON, authHeader)
           .getInputStream();
         BufferedWriter out = new BufferedWriter(new FileWriter(_tmpFile.toFile(), StandardCharsets.UTF_8))) {
      // header line is required; AbstractEdaGenesPlugin discards the first line of the stream
      out.write("point_id\teffect_size\tp_value");
      out.newLine();
      JsonParser parser = new JsonFactory().createParser(in);
      while (parser.nextToken() != JsonToken.END_OBJECT) {
        if ("statistics".equals(parser.currentName())) {
          while (parser.nextToken() != JsonToken.END_ARRAY) {
            Point p = new Point();
            while (parser.nextToken() != JsonToken.END_OBJECT) {
              if (parser.currentName() == null) continue;
              switch(parser.currentName()) {
                case "pointID":
                  parser.nextToken();
                  p.pointId = parser.getText();
                  break;
                case "effectSize":
                  parser.nextToken();
                  p.effectSize = parser.getText();
                  break;
                case "pValue":
                  parser.nextToken();
                  p.pValue = parser.getText();
                  break;
                case "adjustedPValue":
                  parser.nextToken();
                  p.adjustedPValue = parser.currentToken() == JsonToken.VALUE_NULL ? null : parser.getText();
              }
            }
            out.write(p.toString());
            out.newLine();
          }
        }
      }
    }

    return new BufferedInputStream(new FileInputStream(_tmpFile.toFile()));

    /** should return JSON like:
{
    "effectSizeLabel": "log2(Fold Change)",
    "pValueFloor": "1e-200",
    "adjustedPValueFloor": null,
    "statistics": [
        {
            "effectSize": "0.242298022720962",
            "pValue": "0.828149584648419",
            "adjustedPValue": "0.931437237077219",
            "pointID": "OBI_0002623.EUPATH_0009253_Bacteria_Proteobacteria_Proteobacteria_unclassified"
        },
        {
            "effectSize": "-0.288881229204018",
            "pValue": "0.0432024553023979",
            "adjustedPValue": "0.155528839088632",
            "pointID": "OBI_0002623.EUPATH_0009253_Bacteria_Actinobacteria_Actinobacteria"
        },
        {
            "effectSize": "0.079528991325269",
            "pValue": "0.521147648551248",
            "adjustedPValue": "0.852787061265679",
            "pointID": "OBI_0002623.EUPATH_0009253_Bacteria_Firmicutes_Clostridia"
        },
        {
            "effectSize": "0.460715113778634",
            "pValue": "0.009531423577601",
            "adjustedPValue": "0.0802561106694941",
            "pointID": "OBI_0002623.EUPATH_0009253_Bacteria_Firmicutes_Erysipelotrichia"
        },
        {
            "effectSize": "0.651977429118175",
            "pValue": "0.200742684545636",
            "adjustedPValue": "0.516195474545921",
            "pointID": "OBI_0002623.EUPATH_0009253_Bacteria_Firmicutes_Tissierellia"
        },
        {
            "effectSize": "0.336017744530915",
            "pValue": "0.486681385049771",
            "adjustedPValue": "0.852787061265679",
            "pointID": "OBI_0002623.EUPATH_0009253_Bacteria_Proteobacteria_Betaproteobacteria"
        },
        {
            "effectSize": "-0.17692567121528",
            "pValue": "0.911840684146044",
            "adjustedPValue": "0.931437237077219",
            "pointID": "OBI_0002623.EUPATH_0009253_Bacteria_Proteobacteria_Epsilonproteobacteria"
        },
        {
            "effectSize": "-0.746501138245443",
            "pValue": "0.000330749431205946",
            "adjustedPValue": "0.00595348976170704",
            "pointID": "OBI_0002623.EUPATH_0009253_Bacteria_Actinobacteria_Coriobacteriia"
        },
        {
            "effectSize": "0.184535541916011",
            "pValue": "0.781539088791623",
            "adjustedPValue": "0.931437237077219",
            "pointID": "OBI_0002623.EUPATH_0009253_Bacteria_Fusobacteria_Fusobacteriia"
        },
        {
            "effectSize": "-0.16277387261538",
            "pValue": "0.931437237077219",
            "adjustedPValue": "0.931437237077219",
            "pointID": "OBI_0002623.EUPATH_0009253_Eukaryota_Ascomycota_Saccharomycetes"
        },
        {
            "effectSize": "-0.0907783195527249",
            "pValue": "0.747690142844642",
            "adjustedPValue": "0.931437237077219",
            "pointID": "OBI_0002623.EUPATH_0009253_Bacteria_Bacteroidota_Bacteroidia"
        },
        {
            "effectSize": "-0.536320514426692",
            "pValue": "0.410295507192367",
            "adjustedPValue": "0.820591014384734",
            "pointID": "OBI_0002623.EUPATH_0009253_Bacteria_Firmicutes_Firmicutes_unclassified"
        },
        {
            "effectSize": "-0.269624110082278",
            "pValue": "0.0633990309186218",
            "adjustedPValue": "0.190197092755865",
            "pointID": "OBI_0002623.EUPATH_0009253_Bacteria_Firmicutes_Negativicutes"
        },
        {
            "effectSize": "-0.280956635685237",
            "pValue": "0.0133760184449157",
            "adjustedPValue": "0.0802561106694941",
            "pointID": "OBI_0002623.EUPATH_0009253_Bacteria_Firmicutes_Bacilli"
        },
        {
            "effectSize": "-0.177580905613535",
            "pValue": "0.924648007959414",
            "adjustedPValue": "0.931437237077219",
            "pointID": "OBI_0002623.EUPATH_0009253_Bacteria_Chlamydiae_Chlamydiia"
        },
        {
            "effectSize": "-0.13686598606319",
            "pValue": "0.31776611734392",
            "adjustedPValue": "0.714973764023821",
            "pointID": "OBI_0002623.EUPATH_0009253_Bacteria_Proteobacteria_Gammaproteobacteria"
        },
        {
            "effectSize": "-0.138899347072534",
            "pValue": "0.914140740352587",
            "adjustedPValue": "0.931437237077219",
            "pointID": "OBI_0002623.EUPATH_0009253_Bacteria_Proteobacteria_Deltaproteobacteria"
        },
        {
            "effectSize": "2.35756519537476",
            "pValue": "0.0221519393209508",
            "adjustedPValue": "0.0996837269442787",
            "pointID": "OBI_0002623.EUPATH_0009253_Bacteria_Verrucomicrobia_Verrucomicrobiae"
        }
    ]
}
     */
  }

  // status values returned by EDA compute service
  private static final List<String> STATUS_ERROR = List.of("no-such-job", "failed", "expired");
  private static final List<String> STATUS_RUNNING = List.of("queued", "in-progress");
  private static final String STATUS_COMPLETE = "complete";

  private void handleComputeStatus(String edaBaseUrl, String studyId, JSONArray filters,
      String computeName, JSONObject computeConfig, Map<String, String> authHeader) throws DelayedResultException, PluginModelException {
    String url = edaBaseUrl + "/computes/" + computeName + "?autostart=true";
    Map<String,String> headers = new MapBuilder<String,String>()
        .put("Content-Type", "application/json")
        .put("Accept", "*/*")
        .putAll(authHeader)
        .toMap();
    JSONObject body = new JSONObject()
        .put("studyId", studyId)
        .put("config", computeConfig)
        .put("filters", filters)
        .put("derivedVariables", new JSONArray());
    LOG.info("Checking on compute status at URL: " + url + "\n" + body.toString(2));
    try (CloseableResponse response = ClientUtil.makeRequest(url, HttpMethod.POST, Optional.of(body), headers)) {
      if (response.getStatus() == 200) {
        JSONObject json = new JSONObject(ClientUtil.readSmallResponseBody((InputStream)response.getEntity()));
        String status = json.getString("status");
        if (status.equals(STATUS_COMPLETE)) {
          // compute complete; proceed with data fetch
          return;
        }
        if (STATUS_RUNNING.contains(status)) {
          throw new DelayedResultException();
        }
        if (STATUS_ERROR.contains(status)) {
          throw new PluginModelException("Compute job required to fetch this data has errored with status: " + status);
        }
        throw new PluginModelException("Encountered unexpected value for compute job status: " + status);
      }
      else {
        throw new PluginModelException("Unable to fetch compute job status from EDA.  HTTP response code " +
            response.getStatus() + ", response body:\n" + ClientUtil.readSmallResponseBody((InputStream)response.getEntity()));
      }
    }
    catch (IOException | JSONException e) {
      throw new PluginModelException("Unable to fetch compute job status from EDA.", e);
    }
  }

  @Override
  protected Boolean isRetainedRow(String[] edaRow) {
    try {
      //LOG.info("Checking if edaRow of size " + edaRow.length + " should be retained, array = [ " + String.join(", ", edaRow) + " ]");
      double rawEffectSize = Double.valueOf(edaRow[EFFECT_SIZE_COL]);
      double effectSize = Math.abs(rawEffectSize);
      // a point with no adjusted p-value cannot meet an adjusted p-value threshold
      if (_useAdjustedPValue && NO_VALUE.equals(edaRow[ADJUSTED_P_VALUE_COL])) return false;
      double pValue = Math.abs(Double.valueOf(edaRow[_useAdjustedPValue ? ADJUSTED_P_VALUE_COL : P_VALUE_COL]));
      if (!(pValue <= _significanceThreshold && effectSize >= _effectSizeThreshold)) return false;
      return switch (_effectDirection) {
        case UP_ONLY   -> rawEffectSize > 0;
        case DOWN_ONLY -> rawEffectSize < 0;
        default        -> true;
      };
    }
    catch (NumberFormatException e) {
      LOG.warn("Skipping EDA output row in which effectSize or the p-value property being thresholded is not a valid double value. Row = [ " + String.join(", ", edaRow) + " ]", e);
      return false;
    }
  }

  @Override
  protected List<Object[]> convertToTmpTableRows(String[] edaRow) {
    //LOG.info("Converting edaRow of size " + edaRow.length + " from temporary file (tabular), array = [ " + String.join(", ", edaRow) + " ]");
    List<Object[]> rows = new ArrayList<>();
    rows.add(new Object[] {
        edaRow[0], edaRow[EFFECT_SIZE_COL], edaRow[P_VALUE_COL],
        NO_VALUE.equals(edaRow[ADJUSTED_P_VALUE_COL]) ? null : edaRow[ADJUSTED_P_VALUE_COL]
    });
    return rows;
  }

  /**
   * Find the computation containing a volcano plot visualization with
   * the threshold configuration this plugin requires.
   */
  private static JSONObject findVolcanoComputation(JSONArray computations) throws PluginModelException {
    for (int i = 0; i < computations.length(); i++) {
      JSONObject comp = computations.getJSONObject(i);
      JSONArray vizs = comp.optJSONArray("visualizations");
      if (vizs == null) continue;
      for (int j = 0; j < vizs.length(); j++) {
        JSONObject vizDesc = vizs.getJSONObject(j).optJSONObject("descriptor");
        if (vizDesc == null) continue;
        if (!"volcanoplot".equals(vizDesc.optString("type"))) continue;
        JSONObject vizConfig = vizDesc.optJSONObject("configuration");
        if (vizConfig == null) continue;
        if (vizConfig.has("effectSizeThreshold") && vizConfig.has("significanceThreshold")) {
          return comp;
        }
      }
    }
    throw new PluginModelException(
      "Analysis spec does not contain a computation with a volcano plot visualization " +
      "configured with effectSizeThreshold and significanceThreshold.");
  }

}
