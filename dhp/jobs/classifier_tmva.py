"""TMVA adapter.  *** UNTESTED SCAFFOLD ***

Written from memory of the classic PyROOT TMVA API (Factory / DataLoader /
Reader). No ROOT was available when this was written, so it has never been
run; TMVA's API differs between ROOT versions, so check it against the docs
of the version you install. The default classifier (numpy_logreg) is the
tested path. Select this one with `train.classifier: tmva`.

The trained BDT's weights XML is carried through the pipeline as a uint8
array ("tmva_xml") so it commits/validates like any other output. The numpy
placeholders (w, b, mu, sigma) exist only to satisfy the train-output schema.
"""
from __future__ import annotations

import os
import tempfile

import numpy as np

from .classifier import FEATURES


def _root():
    try:
        import ROOT
        return ROOT
    except ImportError as e:  # pragma: no cover
        raise ImportError("train.classifier = tmva needs PyROOT") from e


def fit_predict(X, y, wd, t):
    ROOT = _root()
    tmp = tempfile.mkdtemp(prefix="dhp-tmva-")
    cwd = os.getcwd()
    os.chdir(tmp)
    try:
        ROOT.TMVA.Tools.Instance()
        trees = {}
        for label, mask in (("sig", y == 1), ("bkg", y == 0)):
            cols = {f: X[mask, i].astype(np.float32) for i, f in enumerate(FEATURES)}
            ROOT.RDF.FromNumpy(cols).Snapshot(label, f"{label}.root")
            trees[label] = ROOT.TFile.Open(f"{label}.root")
        fout = ROOT.TFile("tmva_out.root", "RECREATE")
        factory = ROOT.TMVA.Factory("dhp", fout, "!V:!Silent:Transformations=I:AnalysisType=Classification")
        dl = ROOT.TMVA.DataLoader("dataset")
        for f in FEATURES:
            dl.AddVariable(f, "F")
        dl.AddSignalTree(trees["sig"].Get("sig"), 1.0)
        dl.AddBackgroundTree(trees["bkg"].Get("bkg"), 1.0)
        dl.PrepareTrainingAndTestTree(ROOT.TCut(""), "SplitMode=Random:NormMode=NumEvents:!V")
        factory.BookMethod(dl, ROOT.TMVA.Types.kBDT, "BDT", "!V:NTrees=100:MaxDepth=3:BoostType=AdaBoost")
        factory.TrainAllMethods()
        fout.Close()
        xml = open("dataset/weights/dhp_BDT.weights.xml", "rb").read()
    finally:
        os.chdir(cwd)
    model = {"tmva_xml": np.frombuffer(xml, dtype=np.uint8).copy(), "w": np.zeros(len(FEATURES)),
             "b": np.zeros(1), "mu": np.zeros(len(FEATURES)), "sigma": np.ones(len(FEATURES))}
    return model, predict(model, X)


def predict(model, X):
    ROOT = _root()
    from array import array
    tmp = tempfile.mkdtemp(prefix="dhp-tmva-")
    path = os.path.join(tmp, "w.xml")
    open(path, "wb").write(bytes(model["tmva_xml"]))
    reader = ROOT.TMVA.Reader("!Color:!Silent")
    bufs = {f: array("f", [0.0]) for f in FEATURES}
    for f in FEATURES:
        reader.AddVariable(f, bufs[f])
    reader.BookMVA("BDT", path)
    out = np.empty(len(X))
    for i, row in enumerate(X):
        for j, f in enumerate(FEATURES):
            bufs[f][0] = row[j]
        out[i] = reader.EvaluateMVA("BDT")
    return 1.0 / (1.0 + np.exp(-2.0 * out))      # BDT response in [-1,1] -> (0,1) so the [0,1] score check holds
