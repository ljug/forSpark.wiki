. _chap-tpDonneesNumeriques:

################################################################################
Travaux pratiques - Manipulation de données numériques. Exécution d'applications
################################################################################
 
Références externes utiles :

  * `Documentation Spark <https://spark.apache.org/docs/latest/>`_
  * `Documentation API Spark en Scala <https://spark.apache.org/docs/latest/api/scala/index.html#org.apache.spark.package>`_
  * `Documentation langage Scala <http://docs.scala-lang.org>`_

Les exemples ci-dessous reprennent, en partie, ceux des documentations en ligne.


******************************
Données numériques dans MLlib
******************************

MLlib propose des vecteurs locaux et matrices locales (stockés sur un seul nœud de calcul), ainsi que des matrices distribuées sous forme de RDD. Les opérations d'algèbre linéaire se basent sur les librairies Breeze et jblas.

Vecteurs locaux, matrices locales
=================================

Un vecteur local a des indices de type ``Int`` dont la valeur commence à 0 et des valeurs de type ``Double``. MLlib propose des vecteurs denses (classe ``DenseVector``) ou creux (classe ``SparseVector``). Un vecteur dense emploie un seul tableau (*array*) de valeurs. Pour les vecteurs creux deux tableaux sont mis en correspondance, un d'indices et l'autre de valeurs. Voici quelques définitions de vecteurs denses et de vecteurs creux. Pour les essayer, ouvrez une fenêtre terminal et entrez

   .. code-block:: bash

    [cloudera@quickstart ~]$ mkdir tpnum
    [cloudera@quickstart ~]$ cd tpnum
    [cloudera@quickstart tpnum]$ export PATH="$PATH:/usr/lib/spark/bin"
    [cloudera@quickstart tpnum]$ spark-shell

Ensuite, dans l'interpréteur spark,

   .. code-block:: scala

    scala> import org.apache.spark.mllib.linalg.{Vector, Vectors, DenseVector, SparseVector}
    
    // Créer un vecteur dense (1.5, 0.0, 3.5)
    scala> val vectDense = new DenseVector(Array(1.5, 0.0, 3.5))

    // Créer un vecteur dense de dimension 100 avec toutes les composantes 0.0
    scala> val vectZeros = Vectors.zeros(100)

    // Créer un vecteur creux (1.5, 0.0, 3.5) en indiquant les indices et valeurs correspondant aux composantes non nulles
    scala> val vectCreux1 = new SparseVector(3, Array(0, 2), Array(1.5, 3.5))
    scala> val vectCreux2 = new SparseVector(3, Array(0, 2), Array(1.5, 3.5))

    // Accès à une valeur
    scala> println(vectCreux1(1))
    scala> println(vectCreux1(2))
    
    // Test d'égalité entre (contenus des) vecteurs
    scala> vectCreux1.equals(vectCreux2)
    scala> vectCreux1.equals(vectDense)
    scala> vectCreux1.equals(vectZeros)

    // Taille des vecteurs
    scala> vectDense.size    // la méthode size n'a pas d'arguments
    scala> vectZeros.size
    scala> vectCreux1.size
    scala> vectCreux2.size
    
    // Copie profonde d'un vecteur
    scala> val vectCreux3 = vectCreux1.copy    // la méthode copy n'a pas d'arguments

Il est nécessaire d'importer explicitement ``org.apache.spark.mllib.linalg.{Vector, Vectors}`` car Scala importe par défaut ``scala.collection.immutable.Vector``.

Un type particulier de vecteur est également proposé dans MLlib pour faciliter la représentation des données pour l'apprentissage supervisé : vecteur (ou point) étiquetté (*labeled point*). C'est un vecteur local, dense ou creux, associé à une réponse attendue représentée par un ``Double``. Pour un problème régression la valeur attendue est représentée telle quelle par le ``Double``, pour un problème de classification l'étiquette de classe est représentée par une valeur entière de ce ``Double`` : 0 ou 1 pour un problème à 2 classes, 0, 1, 2, ... pour un problème à plus de 2 classes.

   .. code-block:: scala

    scala> import org.apache.spark.mllib.linalg.Vectors // si ce n'est déjà fait
    scala> import org.apache.spark.mllib.regression.LabeledPoint
    
    // Créer un point étiquetté avec une étiquette positive et un vecteur dense
    scala> val pointPos = LabeledPoint(1.0, Vectors.dense(1.0, 0.0, 3.0))

    // Créer un point étiquetté avec une étiquette négative et un vecteur creux
    scala> val pointNeg = LabeledPoint(0.0, Vectors.sparse(3, Array(0, 2), Array(1.0, 3.0)))

Une matrice locale a des indices de type ``Int`` dont la valeur commence à 0 pour les lignes et pour les colonnes, et des valeurs de type ``Double``. MLlib propose uniquement des matrices locales denses, classe ``DenseMatrix``. Les valeurs des éléments d'une telle matrice sont gardés dans un tableau unidimensionnel en concaténant les colonnes successives de la matrice. Un exemple de création d'une matrice dense à 3 lignes et 2 colonnes :

   .. code-block:: scala

    scala> import org.apache.spark.mllib.linalg.{Matrix, Matrices, DenseMatrix}
    
    // Créer une matrice dense ((1.2, 2.3), (3.4, 4.5), (5.6, 6.7))
    scala> val matDense = new DenseMatrix(3, 2, Array(1.2, 3.4, 5.6, 2.3, 4.5, 6.7))

.. admonition:: Question :

   Calculez dans un vecteur ``vectProduit`` le produit entre ``matDense`` et un vecteur dense de composantes (1.0, 2.0). Pour cela, cherchez la méthode à utiliser dans la documentation en ligne de `l'API en Scala <https://spark.apache.org/docs/latest/api/scala/index.html#org.apache.spark.package>`_.

.. ifconfig:: tpscala in ('public')

   .. admonition:: Correction

   	.. code-block:: scala

    	 scala> val vD = new DenseVector(Array(1.0, 2.0))
    	 scala> val vectProduit = matDense.multiply(vD)  // ou matDense multiply vD


Lecture des données numériques
==============================

La lecture de données numériquees à partir de fichiers texte (directement lisibles par un humain), éventuellement écrits avec ``saveAsTextFile`` (voir la séance de TP précédente) peut être faite avec ``MLUtils.loadVectors`` ou ``MLUtils.loadLabeledPoints``. Pour pouvoir utiliser ces fonctions nous chercherons d'abord quelques fichiers de données. Ouvrez une seconde fenêtre terminal et entrez les commandes suivantes :

   .. code-block:: bash

    [cloudera@quickstart ~]$ cd tpnum
    [cloudera@quickstart tpnum]$ mkdir data
    [cloudera@quickstart tpnum]$ cd data
    [cloudera@quickstart data]$ wget http://cedric.cnam.fr/~crucianm/src/geysers.txt
    [cloudera@quickstart data]$ wget http://cedric.cnam.fr/~crucianm/src/geyser.txt
    [cloudera@quickstart data]$ wget https://raw.githubusercontent.com/apache/spark/master/data/mllib/sample_libsvm_data.txt --no-check-certificate

Voici un exemple de création de RDD à partir d'un fichier texte représentant 272 observations (1 observation par ligne) pour 2 variables (une variable est représentée par une colonne) :

   .. code-block:: scala
    
    scala> import org.apache.spark.mllib.util.MLUtils
    scala> import org.apache.spark.rdd.RDD
    
    scala> val lignes = MLUtils.loadVectors(sc, "file:///home/cloudera/tpnum/data/geysers.txt")

Ce RDD sera utilisé dans la suite pour construire une matrice distribuée.

MLlib inclut des fonctions de lecture de vecteurs étiquettés (*labeled point*) dans un format spécifique à la librairie `LIBSVM <http://www.csie.ntu.edu.tw/~cjlin/libsvm/>`_ (le même format est utilisé par `LIBLINEAR <http://www.csie.ntu.edu.tw/~cjlin/liblinear/>`_). C'est un format texte dans lequel chaque ligne représente un vecteur étiquetté creux dans le format suivant ``label index1:value1 index2:value2 ...``, où les indices (>= 1) sont en ordre croissant. Après chargement, les indices sont convertis pour être plutôt >= 0. ``MLUtils.loadLibSVMFile`` permet la lecture de fichiers suivant ce format et la création d'un RDD contenant ces données :

   .. code-block:: scala

    scala> import org.apache.spark.mllib.regression.LabeledPoint
    scala> import org.apache.spark.mllib.util.MLUtils
    scala> import org.apache.spark.rdd.RDD
    
    scala> val exemplesLibSVM: RDD[LabeledPoint] = MLUtils.loadLibSVMFile(sc, "file:///home/cloudera/tpnum/data/sample_libsvm_data.txt")

Il n'est pas indispensable d'écrire ``: RDD[LabeledPoint]`` ci-dessus après ``val exemplesLibSVM``, nous l'avons ajouter simplement pour vous permettre de voir directement le type de ``exemplesLibSVM``. Nous ferons parfois cela dans la suite.

Il est également possible de sauvegarder un RDD[LabeledPoint] dans un format LIBSVM avec ``MLUtils.saveAsLibSVMFile``.

Enfin, des fonctions de lecture spécifiques peuvent être écrites lorsque le format du fichier est spécifique. Par exemple, pour un fichier qui contient un vecteur par ligne, avec des valeurs numériques successives séparées par des espaces :

   .. code-block:: scala

    scala> import org.apache.spark.mllib.linalg.Vectors
    
    scala> val donnees = sc.textFile("file:///home/cloudera/tpnum/data/geyser.txt")
    scala> val lignes2 = donnees.map(s => Vectors.dense(s.split(' ').map(_.toDouble)))
    scala> lignes2.count()

.. admonition:: Question :

   Expliquez le déroulement des opérations lors de la création du RDD ``lignes2``.

.. ifconfig:: tpscala in ('public')

   .. admonition:: Réponse

      Le fichier ``geyser.txt`` est lu dans un RDD ``donnees`` de type texte, dont chaque élément (item) est une ligne de texte. Vous pouvez visualiser le contenu du fichier ``geyser.txt`` en entrant, dans une fenêtre terminal, ``more /home/cloudera/tpnum/data/geyser.txt``. Ensuite, lors de la création du RDD ``lignes2``, les opérations suivantes ont lieu : d'abord, chaque ligne de texte (chaque item de ``donnees``), désignée implicitement par ``s``, qui est une chaîne de caractères, est partitionnée en "mots" séparés par des espaces avec ``s.split(' ')`` pour produire un "tableau" (``Array``, non explicitement indiqué) de "mots" (chaînes de caractères). Chaque élément de ce tableau (chaque "mot"), correspondant à une séquence de caractères qui représente une valeur numérique (visualisez le fichier ``geyser.txt``), est converti en cette valeur numérique en double précision par ``.map(_.toDouble)``. On remarque qu'une méthode ``map`` peut être appliquée aussi sur un ``Array`` (entre autres) et non seulement sur un RDD. On obtient ainsi un "tableau" (``Array``, non explicitement indiqué) à partir duquel est créé un vecteur dense par ``Vectors.dense()``, qui sera un item du RDD ``lignes2``. 


Matrices distribuées
====================

Une matrice distribuée a des indices de type ``Long`` dont la valeur commence à 0 pour les lignes et pour les colonnes, et des valeurs de type ``Double``. MLlib propose trois types de matrices distribuées :
  * ``RowMatrix`` : matrice sans indices de lignes. Une ``RowMatrix`` a comme support un RDD de ses lignes, chaque ligne étant suffisamment courte pour être représentée par un vecteur local. Le nombre de lignes peut en revanche être très élevé.
  * ``IndexedRowMatrix`` : possède des indices des lignes, pour le reste est comme ``RowMatrix``.
  * ``CoordinateMatrix`` : matrice qui utilise comme support un RDD de ses éléments ; format adapté aux matrices qui ont à la fois un grand nombre de lignes et un grand nombre de colonnes mais sont très creuses.

Voici quelques exemples :

   .. code-block:: scala

    scala> import org.apache.spark.mllib.linalg.Vector // si ce n'est déjà fait
    scala> import org.apache.spark.mllib.linalg.distributed.{IndexedRow, IndexedRowMatrix, RowMatrix}
    
    // Créer une RowMatrix à partir d'un RDD[Vector]
    scala> val matLignes: RowMatrix = new RowMatrix(lignes)
    
    // Déterminer la taille de la matrice
    scala> val m = matLignes.numRows()
    scala> val n = matLignes.numCols()
    
    // Créer une IndexedRowMatrix à partir d'un RDD[IndexedRow]
    scala> val idxRows: RDD[IndexedRow] = sc.parallelize(Seq((0L, Vectors.dense(0.0, 1.0, 2.0)),(1L, Vectors.dense(3.0, 4.0, 5.0)),(2L, Vectors.dense(6.0, 7.0, 8.0))).map(x => IndexedRow(x._1, x._2)))
    scala> val matLignesIndexees: IndexedRowMatrix = new IndexedRowMatrix(idxRows)
    
    // Déterminer la taille de la matrice
    scala> val m = matLignesIndexees.numRows()
    scala> val n = matLignesIndexees.numCols()

Il est, enfin, possible de créer une ``CoordinateMatrix`` à partir d'un ``RDD[MatrixEntry]``. 


Opérations sur vecteurs et matrices
===================================

Pour les matrices distribuées ``RowMatrix`` et ``IndexedRowMatrix``, MLlib propose la multiplication à droite par une matrice locale (dense).

.. admonition:: Question :

   Calculez dans une matrice ``matLignes2`` le produit entre ``matLignes`` et la matrice dense ((1.0 0.0) (0.0 1.0)). Pour cela, cherchez la méthode à utiliser dans la documentation en ligne de l'API en Scala.

.. ifconfig:: tpscala in ('public')

   .. admonition:: Correction

   	.. code-block:: scala
         
         scala> val matId2 = new DenseMatrix(2, 2, Array(1.0, 0.0, 0.0, 1.0))
    	 scala> val matLignes2 = matLignes.multiply(matId2)  // ou matLignes multiply matId2

Plusieurs autres opérations sont également proposées pour une ``RowMatrix`` (format m x n, c'est à dire à m lignes et n colonnes), par exemple :
  * ``columnSimilarities(): CoordinateMatrix`` : calcul des similarités cosinus entre les n colonnes de la matrice ; retourne une matrice creuse triangulaire supérieure n x n. 
  * ``computeColumnSummaryStatistics(): MultivariateStatisticalSummary`` : retourne, pour chaque colonne, le nombre d'éléments, la valeur maximale et minimale, la moyenne, la variance, les normes L1 et L2. 
  * ``computeCovariance(): Matrix`` : retourne la matrice des covariances empiriques entre les variables (colonnes), en considérant que chaque ligne est une observation.
  * ``computePrincipalComponents(k: Int): Matrix`` : retourne dans une matrice locale n x k la projection des observations (lignes de la matrice) sur les k premières composantes principales, triées en ordre décroissant des valeurs propres ; l'analyse est appliquée directement, sans centrage (soustraction de la moyenne) ni réduction (division par l'écart-type) des variables (colonnes de la matrice initiale).

Un exemple d'utilisation :

   .. code-block:: scala
    
    // Matrice des variances et covariances
    scala> matLignes.computeCovariance()
    
    // Statistiques par colonne
    scala> val matSummary = matLignes.computeColumnSummaryStatistics()  
    scala> matSummary.count     // nombre d'éléments des colonnes
    scala> matSummary.max       // élément maximal pour chaque colonne
    scala> matSummary.min       // élément minimal pour chaque colonne
    scala> matSummary.mean      // moyenne des éléments par colonne
    scala> matSummary.variance  // variance par colonne
    scala> matSummary.normL1    // norme L1 par colonne
    scala> matSummary.normL2    // norme L2 par colonne
    scala> matSummary.numNonzeros  // nombre d'éléments non nuls par colonne

Question : calculez la matrice des variances et covariances pour ``matLignes2``. Quel rapport a-t-elle avec celle obtenue pour ``matlignes`` ?

Nous examinerons de plus près ``computePrincipalComponents()`` lors du prochain TP.

Certaines de ces opérations ne sont pas directement disponibles pour ``IndexedRowMatrix``, en revanche il est possible de passer par une conversion ``toRowMatrix`` afin d'accéder à toutes les opérations de ``RowMatrix`` :

   .. code-block:: scala

    scala> val matLignes2 = matLignesIndexees.toRowMatrix()

Aussi, la seule opération actuellement disponible sur les ``CoordinateMatrix`` est la conversion à une ``IndexRowMatrix`` dont les lignes sont des vecteurs creux (locaux !) : ``val matLignesIndexees2 = matCoordonnees.toIndexedRowMatrix()``.


*********************************************
Ecrire et exécuter une application dans Spark
*********************************************

Lors du premier TP nous avons utilisé Spark en transmettant, à travers ``spark-shell``, une par une des instructions écrites en Scala. Ce mode de fonctionnement est adapté à l'exécution d'opérations simple et lors de l'étape de mise au point de programmes. Il est toutefois nécessaire de pouvoir écrire des programmes pour Spark (en Scala, dans le cadre de nos TP), de les corriger ou modifier éventuellement et de les lancer en exécution.

Ecriture de l'application
=========================

Nous ferons d'abord une copie locale d'un fichier HTML qui servira de source de données, modifierons la variable d'environnement $PATH et préparerons enfin la structure des répertoires nécessaires. Dans une nouvelle fenêtre terminal entrez les commandes suivantes :

   .. code-block:: bash

    [cloudera@quickstart ~]$ cd tpnum
    [cloudera@quickstart tpnum]$ wget http://cedric.cnam.fr/vertigo/Cours/RCP216/tpSparkScala.html
    [cloudera@quickstart tpnum]$ mkdir -p src/main/scala

.. Lancez un éditeur de texte (``gedit`` par exemple, dans le menu Applications / Accessoires) et copiez dans l'éditeur le programme Scala suivant :

Lancez un éditeur de texte (``KWrite`` par exemple, dans le menu ``Applications_pedagogiques``, sous-menu ``Editeurs``) et copiez dans cet éditeur le programme Scala suivant :

   .. code-block:: scala

    /* SimpleProg.scala */
    import org.apache.spark.SparkContext
    import org.apache.spark.SparkContext._
    import org.apache.spark.SparkConf
    
    object SimpleProg {
      def main(args: Array[String]) {
        val myFile = "file:///home/cloudera/tpnum/tpSparkScala.html"
        val config = new SparkConf().setAppName("Application Simple")
        val sc = new SparkContext(config)
        val myData = sc.textFile(myFile, 2).cache()
        val nbclass = myData.filter(line => line.contains("class")).count()
        val nbjavascript = myData.filter(line => line.contains("javascript")).count()
        println("Lignes avec javascript : %s, lignes avec class : %s".format(nbjavascript, nbclass))
      }
    }

Enregistrez-le dans un fichier ``SimpleProg.scala`` dans le répertoire ``/home/cloudera/tpnum/src/main/scala``.

Ce programme très simple compte le nombre de lignes du fichier ``tpSparkScala.html`` qui contiennent "javascript" et le nombre de lignes qui contiennent "class". Lors de l'utilisation de ``spark-shell`` un objet ``SparkContext`` était créé automatiquement. Lorsqu'on écrit une application autonome il est nécessaire d'initialiser un objet ``SparkContext`` explicitement. Pour cela, il est nécessaire d'appeler le constructeur de ``SparkContext`` avec un objet ``SparkConf``. 

Question : quel est l'intérêt de l'utilisation de ``.cache()`` pour le RDD ``myData`` ?

Le programme dépendant de l'API Spark, nous préparerons aussi un programme de configuration pour SBT, ``simpleprog.sbt``, qui indique les dépendances nécessaires. Pour cela, lancez l'éditeur de texte et copiez dans l'éditeur les lignes suivantes (attention, les lignes vides de séparation sont nécessaires !) :

   .. code-block:: bash

    name := "Simple Programme"
    
    version := "1.0"
    
    scalaVersion := "2.10.4"
    
    libraryDependencies += "org.apache.spark" %% "spark-core" % "1.3.0"

Il faut indiquer les versions de Scala et de Spark qui sont installées sur votre système (ici 2.10.4 et respectivement 1.3.0). Enregistrez ce texte dans un fichier ``simpleprog.sbt`` dans le répertoire ``/home/cloudera/tpnum``

Si SBT n'est pas présent sur votre système, il est nécessaire de l'installer (voir `http://www.scala-sbt.org/0.13/tutorial/index.html <http://www.scala-sbt.org/0.13/tutorial/index.html>`_). Dans le cadre des TP, pour l'installer entrez les commandes suivantes dans une fenêtre terminal :

   .. code-block:: bash

    [cloudera@quickstart tpnum]$ curl https://bintray.com/sbt/rpm/rpm | tee /etc/yum.repos.d/bintray-sbt-rpm.repo
    [cloudera@quickstart tpnum]$ sudo yum install sbt

Il est maintenant possible de créer avec SBT le ``.jar`` contenant le programme. Dans une fenêtre terminal (shell), entrez les commandes suivantes :

   .. code-block:: bash

    [cloudera@quickstart ~]$ cd tpnum
    [cloudera@quickstart tpnum]$ sbt package

Durant les env. 20 minutes nécessaires à SBT pour la création du premier ``.jar`` (rassurez-vous, ce sera beaucoup plus rapide pour les suivants) vous pouvez poursuivre la lecture du support de TP.


Lancement en exécution avec spark-submit
========================================

Dès que SBT a terminé la création de ``simple-programme_2.10-1.0.jar`` (affichage de ``[info] Packaging {..}/{..}/target/scala-2.10/simple-programme_2.10-1.0.jar``) il est possible de lancer en exécution l'application avec ``spark-submit``. Le script ``spark-submit`` permet d'utiliser tous les *cluster managers* que Spark sait gérer, de façon transparente à l'application. Dans une fenêtre terminal (shell), entrez :

   .. code-block:: bash

    [cloudera@quickstart tpnum]$ spark-submit --class "SimpleProg" --master local target/scala-2.10/simple-programme_2.10-1.0.jar

si tout se passe bien, vous devriez obtenir la réponse

   .. code-block:: bash

                                 ...
                                 Lignes avec javascript : 5, lignes avec class : 231

Les options transmises à ``spark-submit`` sont :
  * ``--class`` : le point d'entrée pour l'application, ici ``SimpleProg`` ;
  * ``--master`` : l'URL du ``master`` sur le cluster, ici ``local`` qui demande l'exécution de l'application en local sur un seul cœur (``local[2]`` : sur 2 cœurs, ``local``: sur tous les cœurs disponibles)

D'autres options sont souvent utilisées :

   .. code-block:: bash

    [cloudera@quickstart tpnum]$ spark-submit \
                                 --class <main-class>
                                 --master <master-url> \
                                 --deploy-mode <deploy-mode> \
                                 --conf <key>=<value> \
                                 ... # autres options
                                 <application-jar> \
                                 [arguments de l'application]

avec
  * ``--deploy-mode`` : s'il faut faire tourner le *driver* sur un des nœuds du cluster (``cluster``) ou localement sur un client externe (``client``) (par défaut ``client``) ;
  * ``--conf`` : propriétés de configuration de Spark en format "clé=valeur" ;
  * ``application-jar`` : chemin vers un ``.jar`` "empaqueté" (*bundled*) contenant l'application et toutes les dépendances et obtenu avec SBT ; l'URL doit être visible à partir de chaque nœud du cluster ;
  * ``application-arguments`` : si nécessaire, arguments à passer à la méthode ``main`` de l'application.

La totalité des options, dont certaines spécifiques au *cluster manager* employé, peuvent être obtenues avec ``spark-submit --help``. Aussi, des informations détaillées sur le processus de lancement et sur l'exécution peuvent être obtenues en ajoutant l'option ``--verbose`` lors du lancement de ``spark-submit``.

Des informations de configuration sont également présentes dans ``(/usr/lib/spark/)conf/spark-defaults.conf``, mais sont moins prioritaires que les options indiquées en ligne de commande lors du lancement de ``spark-submit``.
